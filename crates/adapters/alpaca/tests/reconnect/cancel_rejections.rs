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

use axum::{response::IntoResponse, routing::patch};
use nautilus_common::{
    messages::execution::TradingCommand,
    msgbus::{self, TypedHandler},
};
use nautilus_live::{
    execution::{config::ExecutionManagerConfig, manager::ExecutionManager},
    runner::AsyncRunner,
    testing::ExecutionHarness,
};
use nautilus_model::{
    events::{OrderPendingUpdate, order::spec::OrderModifyRejectedSpec},
    identifiers::new_generic_spread_id,
    instruments::{
        InstrumentAny,
        stubs::{equity_aapl, option_spread},
    },
    orders::stubs::TestOrderEventStubs,
};

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reply {
    Rejected,
    Acknowledged,
    Timeout,
}

#[rstest]
#[case::http_rejection_preserves_pending_modify(Reply::Rejected, false)]
#[case::single_leg_stream_rejection(Reply::Acknowledged, false)]
#[case::combo_parent_stream_rejection(Reply::Acknowledged, true)]
#[case::timeout_then_broker_cancellation(Reply::Timeout, false)]
#[tokio::test]
async fn cancel_outcome_retains_its_source(#[case] reply: Reply, #[case] combo: bool) {
    tokio::time::timeout(
        Duration::from_secs(8),
        exercise_cancel_outcome(reply, combo),
    )
    .await
    .expect("Alpaca cancel outcome was not delivered");
}

async fn exercise_cancel_outcome(reply: Reply, combo: bool) {
    let (harness, local) = working_order(combo, 1);
    let id = local.client_order_id();
    let venue = local.venue_order_id().unwrap();

    let (requests, mut requested) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number":"TEST","currency":"USD","cash":"10000"}))
            }),
        )
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders/{id}",
            axum::routing::delete(async move |Path(target): Path<String>| {
                let (send, recv) = oneshot::channel::<axum::response::Response>();
                requests.send((target, send)).unwrap();
                recv.await.unwrap()
            }),
        );
    let stop_http = CancellationToken::new();
    let (mut client, mut socket, mut events, server) =
        connect(app, harness.cache().clone(), stop_http.clone()).await;
    let cancel_id = UUID4::new();
    let mut manager = ExecutionManager::new(
        harness.clock().clone(),
        harness.cache().clone(),
        ExecutionManagerConfig {
            inflight_threshold_ms: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let modify_id = UUID4::new();
    if reply == Reply::Rejected {
        // A separate command is already in flight on this order when the DELETE is sent.
        mark_pending_modify(&harness, &local, modify_id, None);
        manager.register_inflight(id, modify_id);
    }
    harness.mark_pending_cancel(&local, Some(cancel_id));
    manager.register_inflight(id, cancel_id);
    let (published, mut strategy_events) = mpsc::unbounded_channel();
    let handler = TypedHandler::from(move |event: &OrderEventAny| {
        published.send(event.clone()).unwrap();
    });
    let topic = format!("events.order.{}", local.strategy_id()).into();
    msgbus::subscribe_order_events(topic, handler.clone(), None);
    client
        .cancel_order(CancelOrder::new(
            local.trader_id(),
            Some(harness.client_id()),
            local.strategy_id(),
            local.instrument_id(),
            id,
            Some(venue),
            cancel_id,
            0.into(),
            None,
            None,
        ))
        .unwrap();
    let (target, mut response) = requested.recv().await.unwrap();
    assert_eq!(target, venue.as_str());
    match reply {
        Reply::Rejected => response
            .send(
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({"code":42_210_000,"message":"order cannot be canceled"})),
                )
                    .into_response(),
            )
            .unwrap(),
        Reply::Acknowledged => response
            .send(StatusCode::NO_CONTENT.into_response())
            .unwrap(),
        Reply::Timeout => response.closed().await,
    }
    // Drain the HTTP connection before supplying any independent order-stream evidence.
    stop_http.cancel();
    server.await.unwrap().unwrap();
    if reply != Reply::Rejected {
        assert!(
            events.try_recv().is_err(),
            "HTTP generated an unexpected order outcome"
        );
        let mut row = order(venue.as_str(), false);
        row["client_order_id"] = json!(id.as_str());
        row["type"] = json!("limit");
        row["limit_price"] = json!("2.00");
        if combo {
            row["order_class"] = json!("mleg");
            row["symbol"] = json!("");
            row["asset_class"] = json!("");
            row["side"] = json!("");
        }
        let event = if reply == Reply::Timeout {
            row["status"] = json!("canceled");
            "canceled"
        } else {
            "order_cancel_rejected"
        };
        update(&mut socket, event, &row).await;
    }
    let Some(ExecutionEvent::Order(event)) = events.recv().await else {
        panic!("Expected Alpaca order event");
    };
    manager.observe_order_event(&event);
    harness.exec_engine().borrow_mut().process(&event);
    let delivered = strategy_events
        .try_recv()
        .expect("Expected event on the strategy order topic");
    assert_eq!(delivered.client_order_id(), id);
    assert_eq!(delivered.venue_order_id(), Some(venue));
    match (reply, delivered) {
        (Reply::Rejected, OrderEventAny::CancelRejected(e)) => {
            assert_eq!(e.causation_id, Some(cancel_id));
            assert_eq!(e.reason.as_str(), "order cannot be canceled");
            assert_eq!(
                harness.cache().borrow().order(&id).unwrap().status(),
                OrderStatus::PendingUpdate
            );
            assert!(matches!(manager.check_inflight_orders().queries.as_slice(),
                [TradingCommand::QueryOrder(q)] if q.client_order_id == id));
            // Settling the other command now removes the last reason to query this order.
            let mut modify = OrderModifyRejectedSpec::builder()
                .trader_id(local.trader_id())
                .strategy_id(local.strategy_id())
                .instrument_id(local.instrument_id())
                .client_order_id(id)
                .venue_order_id(venue)
                .account_id(harness.account_id())
                .build();
            modify.causation_id = Some(modify_id);
            manager.observe_order_event(&OrderEventAny::ModifyRejected(modify));
            assert!(manager.check_inflight_orders().queries.is_empty());
        }
        (Reply::Acknowledged, OrderEventAny::CancelRejected(e)) => {
            assert_eq!(e.causation_id, None);
            assert_eq!(e.ts_event, TS.parse::<UnixNanos>().unwrap());
            assert_eq!(
                harness.cache().borrow().order(&id).unwrap().status(),
                OrderStatus::Accepted
            );
        }
        (Reply::Timeout, OrderEventAny::Canceled(_)) => {
            assert_eq!(
                harness.cache().borrow().order(&id).unwrap().status(),
                OrderStatus::Canceled
            );
        }
        (_, event) => panic!("Unexpected strategy event {event:?}"),
    }
    msgbus::unsubscribe_order_events(topic, &handler);
    client.disconnect().await.unwrap();
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(event, ExecutionEvent::Order(_)),
            "Duplicate order outcome: {event:?}"
        );
    }
}

fn modify_api(orders: axum::routing::MethodRouter) -> Router {
    Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/orders/{id}", orders)
        .fallback(|| async { Json(json!([])) })
}

#[tokio::test]
async fn original_fill_before_upsize_dispatch_denies_the_unsent_command() {
    let (harness, local) = working_order(false, 1);
    let id = local.client_order_id();
    let venue = local.venue_order_id().unwrap();
    let (patches, mut patched) = mpsc::unbounded_channel();
    let app = modify_api(patch(async move || {
        patches.send(()).unwrap();
        StatusCode::UNPROCESSABLE_ENTITY
    }));
    let (mut client, mut socket, mut events, server) =
        connect(app, harness.cache().clone(), CancellationToken::new()).await;
    let command_id = UUID4::new();
    let quantity = Some(Quantity::from(2));
    mark_pending_modify(&harness, &local, command_id, quantity);

    // The cache has the strategy's pending update while the command is still queued
    let mut row = order(venue.as_str(), true);
    row["client_order_id"] = json!(id.as_str());
    row["type"] = json!("limit");
    row["limit_price"] = json!("2.00");
    socket
        .send(Message::text(
            json!({
                "stream":"trade_updates",
                "data":{"event":"fill","order":row,"timestamp":TS,"qty":"1","price":"2.00"}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let Some(ExecutionEvent::Order(fill @ OrderEventAny::Filled(_))) =
        tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
    else {
        panic!("Expected the original fill");
    };
    harness.exec_engine().borrow_mut().process(&fill);
    let current = || harness.cache().borrow().order_owned(&id).unwrap();
    assert_eq!(current().status(), OrderStatus::PendingUpdate);

    client
        .modify_order(ModifyOrder::new(
            local.trader_id(),
            Some(harness.client_id()),
            local.strategy_id(),
            local.instrument_id(),
            id,
            Some(venue),
            quantity,
            None,
            None,
            command_id,
            0.into(),
            None,
            None,
        ))
        .unwrap();
    let Some(ExecutionEvent::Order(OrderEventAny::ModifyDenied(denied))) =
        tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
    else {
        panic!("Expected a local denial for the queued upsize");
    };
    assert_eq!(denied.causation_id, Some(command_id));
    assert_eq!(
        denied.reason.as_str(),
        "Cannot modify a closed Alpaca order"
    );
    harness
        .exec_engine()
        .borrow_mut()
        .process(&OrderEventAny::ModifyDenied(denied));
    assert_eq!(current().status(), OrderStatus::Filled);
    assert_eq!(current().filled_qty(), Quantity::from(1));
    client.disconnect().await.unwrap();
    assert!(patched.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn original_fill_after_downsize_uses_the_working_quantity() {
    let (harness, local) = working_order(false, 3);
    let id = local.client_order_id();
    let current = || harness.cache().borrow().order_owned(&id).unwrap();
    let (patches, mut patched) = mpsc::unbounded_channel();
    let app = modify_api(patch(
        async move |Path(previous): Path<String>, Json(body): Json<Value>| {
            let (next, status) = if previous == "B" {
                ("C", "pending_new")
            } else {
                ("B", "new")
            };
            let mut row = order(next, false);
            row["status"] = json!(status);
            row["replaces"] = json!(previous);
            row["type"] = json!("limit");
            row["client_order_id"] = body["client_order_id"].clone();
            row["limit_price"] = body["limit_price"].clone();
            row["qty"] = body["qty"].clone();
            patches.send(row.clone()).unwrap();
            Json(row)
        },
    ));
    let (client, mut socket, mut events, server) =
        connect(app, harness.cache().clone(), CancellationToken::new()).await;
    harness.register_client(Box::new(client)).unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        harness.modify_via_risk(&local, Some("500.00".into()), Some(Quantity::from(1)));
        let mut working = patched.recv().await.unwrap();
        let downsize = events.recv().await.unwrap();

        // B is working for one share while the cache still shows three
        assert_eq!(current().quantity(), Quantity::from(3));
        harness.modify_via_risk(&local, Some("499.00".into()), Some(Quantity::from(2)));
        let proposal = patched.recv().await.unwrap();
        assert_eq!(proposal["replaces"], "B");
        assert_eq!(proposal["qty"], "2");
        AsyncRunner::handle_exec_event(downsize);
        assert_eq!(current().quantity(), Quantity::from(1));
        assert_eq!(current().pending_fill_quantity_limit(), Quantity::from(2));

        working["status"] = json!("filled");
        working["filled_qty"] = json!("1");
        update(&mut socket, "fill", &working).await;
        while !current().is_closed() {
            AsyncRunner::handle_exec_event(events.recv().await.unwrap());
        }
    })
    .await
    .expect("The working order should close without a status query");
    let cached = current();
    assert_eq!(cached.status(), OrderStatus::Filled);
    assert_eq!(cached.venue_order_id(), Some("B".into()));
    assert_eq!(cached.filled_qty(), Quantity::from(1));
    assert_eq!(cached.pending_fill_quantity_limit(), Quantity::from(1));
    server.abort();
}

fn working_order(combo: bool, quantity: i64) -> (ExecutionHarness, OrderAny) {
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let account = AccountId::from("ALPACA-001");
    let id = ClientOrderId::from("LOCAL");
    let venue = VenueOrderId::from("7eaf8583-6ffa-4b4e-9089-84a846578deb");
    let instrument: InstrumentAny = if combo {
        let mut spread = option_spread();
        spread.id = new_generic_spread_id(&[
            ("SPY270115C00500000.ALPACA".into(), 1),
            ("SPY270115C00505000.ALPACA".into(), -1),
        ])
        .unwrap();
        spread.into()
    } else {
        let mut equity = equity_aapl();
        equity.id = "SPY.ALPACA".into();
        equity.raw_symbol = "SPY".into();
        equity.into()
    };
    let harness = ExecutionHarness::new(trader, client_id, account, instrument);
    let mut local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(harness.instrument_id())
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(quantity))
        .price(Price::from("2.00"))
        .build();
    local
        .apply(TestOrderEventStubs::submitted(&local, account))
        .unwrap();
    local
        .apply(TestOrderEventStubs::accepted(&local, account, venue))
        .unwrap();
    harness
        .cache()
        .borrow_mut()
        .add_order(local.clone(), None, Some(client_id), false)
        .unwrap();

    (harness, local)
}

fn mark_pending_modify(
    harness: &ExecutionHarness,
    local: &OrderAny,
    modify_id: UUID4,
    quantity: Option<Quantity>,
) {
    let mut pending = OrderPendingUpdate::new(
        local.trader_id(),
        local.strategy_id(),
        local.instrument_id(),
        local.client_order_id(),
        local.account_id(),
        UUID4::new(),
        0.into(),
        0.into(),
        false,
        local.venue_order_id(),
        quantity,
    );
    pending.causation_id = Some(modify_id);
    harness
        .cache()
        .borrow_mut()
        .update_order(&OrderEventAny::PendingUpdate(pending))
        .unwrap();
}
