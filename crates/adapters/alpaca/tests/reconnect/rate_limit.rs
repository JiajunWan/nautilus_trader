// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Order outcomes when Alpaca request capacity runs out.

use axum::http::Method;
use nautilus_common::messages::execution::{CancelOrder, ModifyOrder};
use nautilus_model::orders::stubs::TestOrderEventStubs;

use super::*;

async fn next_order(events: &mut mpsc::UnboundedReceiver<ExecutionEvent>) -> OrderEventAny {
    let Some(ExecutionEvent::Order(event)) =
        tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
    else {
        panic!("Expected an order event");
    };
    event
}

#[rstest]
#[case::current(Some("CURRENT"))]
#[case::stream_accepted(None)]
#[case::stream_replaced(Some("ORIGINAL"))]
#[tokio::test]
async fn local_exhaustion_releases_replacement_and_rejects_each_unsent_command(
    #[case] cached_venue: Option<&str>,
) {
    let (sent, mut requests) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async {
                (
                    [("X-RateLimit-Limit", "1")],
                    Json(json!({"currency":"USD","cash":"10000"})),
                )
            }),
        )
        .fallback(async move |method: Method| {
            sent.send(method).unwrap();
            StatusCode::INTERNAL_SERVER_ERROR
        });
    let cache = Rc::new(RefCell::new(Cache::default()));
    let trader = TraderId::from("TEST-001");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(instrument)
        .client_order_id("LOCAL".into())
        .time_in_force(TimeInForce::Day)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("500.00"))
        .build();
    let account = AccountId::from("ALPACA-001");
    if let Some(venue) = cached_venue {
        order = startup::accept_order(order, account, venue);
    } else {
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
    }
    let client_id = Some(ClientId::from("ALPACA"));
    cache
        .borrow_mut()
        .add_order(order.clone(), None, client_id, false)
        .unwrap();
    let (mut client, mut socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;

    // The stream can confirm the target before the engine applies the event to the cache
    let active = Some("CURRENT".into());
    if order.venue_order_id() != active {
        let mut row = super::order("CURRENT", false);
        row["type"] = json!("limit");
        row["limit_price"] = json!("500.00");
        if let Some(previous) = cached_venue {
            row["replaces"] = json!(previous);
        } else {
            row["client_order_id"] = json!("LOCAL");
        }
        cancels::update(&mut socket, "new", &row).await;
        assert_eq!(next_order(&mut events).await.venue_order_id(), active);
    }

    let modify = |command| {
        ModifyOrder::new(
            trader,
            client_id,
            order.strategy_id(),
            instrument,
            order.client_order_id(),
            order.venue_order_id(),
            None,
            Some(Price::from("499.00")),
            None,
            command,
            0.into(),
            None,
            None,
        )
    };
    let update_id = UUID4::new();
    let cancel_id = UUID4::new();
    client.modify_order(modify(update_id)).unwrap();
    client
        .cancel_order(CancelOrder::new(
            trader,
            client_id,
            order.strategy_id(),
            instrument,
            order.client_order_id(),
            order.venue_order_id(),
            cancel_id,
            0.into(),
            None,
            None,
        ))
        .unwrap();
    let mut denied = Vec::new();

    for _ in 0..2 {
        let event = next_order(&mut events).await;
        assert_eq!(event.client_order_id(), order.client_order_id());
        assert_eq!(event.venue_order_id(), active);
        match event {
            OrderEventAny::ModifyDenied(e) => {
                assert_eq!(e.causation_id, Some(update_id));
                assert!(e.reason.contains("rate limit"));
                denied.push(update_id);
            }
            OrderEventAny::CancelDenied(e) => {
                assert_eq!(e.causation_id, Some(cancel_id));
                assert!(e.reason.contains("rate limit"));
                denied.push(cancel_id);
            }
            event => panic!("Expected a local denial, received {event:?}"),
        }
    }
    assert_ne!(denied[0], denied[1]);
    // A new modify can target the same UUID and reaches the quota check again
    let next_id = UUID4::new();
    client.modify_order(modify(next_id)).unwrap();
    assert!(
        matches!(next_order(&mut events).await, OrderEventAny::ModifyDenied(e)
        if e.causation_id == Some(next_id)
            && e.venue_order_id == active
            && e.reason.contains("rate limit"))
    );

    let orders = bracket_orders(trader, instrument, 1);
    let ids = orders.each_ref().map(|order| order.client_order_id());
    submit_bracket(&client, &cache, orders);

    for id in ids {
        assert!(
            matches!(next_order(&mut events).await, OrderEventAny::Submitted(e)
            if e.client_order_id == id)
        );
    }

    for id in ids {
        assert!(
            matches!(next_order(&mut events).await, OrderEventAny::Rejected(e)
            if e.client_order_id == id && e.reason.contains("rate limit"))
        );
    }
    client.disconnect().await.unwrap();
    assert!(requests.try_recv().is_err());
    assert!(events.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn throttled_bracket_waits_for_venue_evidence_without_resubmitting() {
    let (sent, mut requests) = mpsc::unbounded_channel();
    let lookup = sent.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route(
            "/v2/orders",
            get(|| async { Json(json!([])) }).post(async move || {
                sent.send(Method::POST).unwrap();
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [
                        ("X-RateLimit-Remaining", "0".to_string()),
                        (
                            "X-RateLimit-Reset",
                            (jiff::Timestamp::now().as_second() + 60).to_string(),
                        ),
                    ],
                    Json(json!({"code":42_910_000,"message":"request limit exceeded"})),
                )
            }),
        )
        .route(
            "/v2/orders:by_client_order_id",
            get(async move || {
                lookup.send(Method::GET).unwrap();
                StatusCode::NOT_FOUND
            }),
        )
        .fallback(|| async { Json(json!([])) });
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, mut socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;
    let orders = bracket_orders("TEST-001".into(), "SPY.ALPACA".into(), 1);
    submit_bracket(&client, &cache, orders);

    for method in [Method::POST, Method::GET] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), requests.recv())
                .await
                .unwrap(),
            Some(method)
        );
    }

    for _ in 0..3 {
        assert!(matches!(
            next_order(&mut events).await,
            OrderEventAny::Submitted(_)
        ));
    }
    let root = bracket_row("ROOT-UUID", "ROOT", "limit", "buy", false);
    cancels::update(&mut socket, "new", &root).await;
    assert!(
        matches!(next_order(&mut events).await, OrderEventAny::Accepted(e)
        if e.client_order_id.as_str() == "ROOT" && e.venue_order_id.as_str() == "ROOT-UUID")
    );
    client.disconnect().await.unwrap();
    assert!(requests.try_recv().is_err());
    assert!(events.try_recv().is_err());
    server.abort();
}
