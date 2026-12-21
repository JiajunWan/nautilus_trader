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

use axum::routing::post;
use nautilus_common::cache::OrderLookupError;
use nautilus_model::{
    enums::TriggerType,
    events::{
        OrderCancelRejected,
        order::spec::{OrderPendingCancelSpec, OrderPendingUpdateSpec, OrderReleasedSpec},
    },
    orders::stubs::TestOrderEventStubs,
};

use super::*;

fn cancel_api() -> (Router, mpsc::UnboundedReceiver<String>) {
    let (deletes, deleted) = mpsc::unbounded_channel();
    let account_deletes = deletes.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(|| async { Json(json!([])) }).delete(async move || {
                account_deletes.send("ACCOUNT-WIDE".to_string()).unwrap();
                StatusCode::NO_CONTENT
            }),
        )
        .route(
            "/v2/orders/{id}",
            axum::routing::delete(async move |Path(id): Path<String>| {
                let reject = id == "OTHER";
                deletes.send(id).unwrap();

                if reject {
                    Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({"message":"order cannot be canceled"})),
                    ))
                } else {
                    Ok(StatusCode::NO_CONTENT)
                }
            }),
        );
    (app, deleted)
}

fn cancel_all() -> CancelAllOrders {
    CancelAllOrders::new(
        "TEST-001".into(),
        Some("ALPACA".into()),
        "S-001".into(),
        "SPY.ALPACA".into(),
        Some(OrderSide::Buy),
        UUID4::new(),
        0.into(),
        None,
        Some(UUID4::new()),
    )
}

async fn assert_deletes(deleted: &mut mpsc::UnboundedReceiver<String>, expected: &[&str]) {
    let mut targets = Vec::new();

    for _ in expected {
        let id = tokio::time::timeout(Duration::from_secs(2), deleted.recv())
            .await
            .unwrap_or_else(|_| panic!("Missing DELETE, received {targets:?}"))
            .unwrap();
        targets.push(id);
    }
    targets.sort_unstable();
    assert_eq!(targets, expected);
    assert!(
        tokio::time::timeout(Duration::from_millis(60), deleted.recv())
            .await
            .is_err(),
        "Unexpected additional DELETE"
    );
}

async fn cancel_rejection(
    events: &mut mpsc::UnboundedReceiver<ExecutionEvent>,
) -> OrderCancelRejected {
    let Some(ExecutionEvent::Order(OrderEventAny::CancelRejected(rejected))) =
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
    else {
        panic!("Expected a cancellation rejection");
    };
    rejected
}

#[tokio::test]
async fn selects_owned_orders_across_strategies_and_preserves_rejection_cause() {
    let (app, mut deleted) = cancel_api();
    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut command = cancel_all();
    let root = UUID4::new();
    command.causation_id = Some(root);
    let client_id = command.client_id;
    let account = AccountId::from("ALPACA-001");
    let spy = command.instrument_id;
    let owner = command.strategy_id;
    let other = StrategyId::from("S-002");
    let buy = OrderSide::Buy;
    let add = |id: &str, strategy, client, account, instrument, side| {
        let order =
            startup::accepted_order(command.trader_id, strategy, account, instrument, id, side);
        cache
            .borrow_mut()
            .add_order(order, None, client, false)
            .unwrap();
    };
    add("OWN", owner, client_id, account, spy, buy);
    add("OTHER", other, client_id, account, spy, buy);
    add("SELL", owner, client_id, account, spy, OrderSide::Sell);
    add("QQQ", owner, client_id, account, "QQQ.ALPACA".into(), buy);
    add("ACCOUNT", owner, client_id, "ALPACA-002".into(), spy, buy);
    add("CLIENT", owner, Some("SECOND".into()), account, spy, buy);
    add("UNKNOWN", owner, None, account, spy, buy);
    add("PENDING", owner, client_id, account, spy, buy);
    add("MODIFY", owner, client_id, account, spy, buy);
    add("CLOSED", owner, client_id, account, spy, buy);
    let (mut client, _socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;

    // Imported after connect, so only the cache knows this order.
    add(
        "MANUAL",
        StrategyId::external(),
        client_id,
        account,
        spy,
        buy,
    );
    let pending = OrderPendingCancelSpec::builder()
        .trader_id(command.trader_id)
        .strategy_id(owner)
        .instrument_id(spy)
        .client_order_id("PENDING".into())
        .account_id(account)
        .venue_order_id("PENDING".into())
        .build();
    let modify = OrderPendingUpdateSpec::builder()
        .trader_id(command.trader_id)
        .strategy_id(owner)
        .instrument_id(spy)
        .client_order_id("MODIFY".into())
        .account_id(account)
        .venue_order_id("MODIFY".into())
        .build();
    let closed = cache.borrow().order_owned(&"CLOSED".into()).unwrap();
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::PendingCancel(pending))
        .unwrap();
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::PendingUpdate(modify))
        .unwrap();
    cache
        .borrow_mut()
        .update_order(&TestOrderEventStubs::canceled(
            &closed,
            account,
            closed.venue_order_id(),
        ))
        .unwrap();

    client.cancel_all_orders(command).unwrap();
    assert_deletes(&mut deleted, &["MANUAL", "MODIFY", "OTHER", "OWN"]).await;
    let rejected = cancel_rejection(&mut events).await;
    assert_eq!(rejected.strategy_id, other);
    assert_eq!(rejected.client_order_id, ClientOrderId::from("OTHER"));
    assert_eq!(rejected.causation_id, Some(root));
    assert!(events.try_recv().is_err());
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::stream_and_post(false, &["FIRST", "SECOND"])]
#[case::fill_before_post(true, &["SECOND"])]
#[tokio::test]
async fn waits_for_dispatched_slices_before_and_after_the_first_cache_event(
    #[case] fill_first: bool,
    #[case] expected: &[&str],
    #[values(OrderStatus::Initialized, OrderStatus::Released)] before_submit: OrderStatus,
) {
    let (app, mut deleted) = cancel_api();
    let (posts, mut posted) = mpsc::unbounded_channel();
    let app = app.route(
        "/v2/orders",
        post(async move |Json(body): Json<Value>| {
            let (send, receive) = oneshot::channel::<Value>();
            posts.send((body["client_order_id"].clone(), send)).unwrap();
            Json(receive.await.unwrap())
        }),
    );
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, mut socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;
    let command = cancel_all();
    client.cancel_all_orders(command.clone()).unwrap();
    assert_deletes(&mut deleted, &[]).await;

    let limit = |id: &str| {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .trader_id(command.trader_id)
            .strategy_id(command.strategy_id)
            .instrument_id(command.instrument_id)
            .client_order_id(id.into())
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("500.00"))
            .time_in_force(TimeInForce::Day);
        builder
    };
    let add = |order| {
        cache
            .borrow_mut()
            .add_order(order, None, command.client_id, false)
            .unwrap();
    };
    add(limit("EMULATED")
        .emulation_trigger(TriggerType::BidAsk)
        .build());
    add(limit("LOCAL")
        .exec_algorithm_id("SPLIT".into())
        .exec_spawn_id("LOCAL".into())
        .build());
    cache
        .borrow_mut()
        .mark_order_algorithm_handoff("LOCAL".into());

    let mut submit_slice = async |id: &str, status: OrderStatus| {
        let mut local = limit(id)
            .exec_algorithm_id("SPLIT".into())
            .exec_spawn_id("SPLIT".into())
            .build();

        if status == OrderStatus::Released {
            let released = OrderReleasedSpec::builder()
                .trader_id(command.trader_id)
                .strategy_id(command.strategy_id)
                .instrument_id(command.instrument_id)
                .client_order_id(local.client_order_id())
                .build();
            local.apply(OrderEventAny::Released(released)).unwrap();
        }

        let submit = SubmitOrder::from_order(
            &local,
            command.trader_id,
            command.client_id,
            None,
            UUID4::new(),
            0.into(),
        );
        add(local);
        client.submit_order(submit).unwrap();
        cache.borrow_mut().mark_orders_dispatched([id.into()]);

        let Some(ExecutionEvent::Order(event @ OrderEventAny::Submitted(_))) = events.recv().await
        else {
            panic!("Expected a submitted slice");
        };

        if status == OrderStatus::Submitted {
            cache.borrow_mut().update_order(&event).unwrap();
        }
        assert_eq!(
            cache.borrow().order_ref(&id.into()).unwrap().status(),
            status
        );
        let (posted_id, reply) = tokio::time::timeout(Duration::from_secs(2), posted.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(posted_id, id);
        reply
    };
    let first_reply = submit_slice("SPLIT-E1", OrderStatus::Submitted).await;
    let second_reply = submit_slice("SPLIT", before_submit).await;

    client.cancel_all_orders(command).unwrap();
    // An overlapping request must leave the existing waiters in place.
    client.cancel_all_orders(cancel_all()).unwrap();
    assert!(events.try_recv().is_err());
    assert!(deleted.try_recv().is_err());

    // The first slice gets its UUID from the stream, the second from POST.
    let receipt = |venue, client| {
        let mut row = order(venue, false);
        row["client_order_id"] = json!(client);
        row["type"] = json!("limit");
        row["limit_price"] = json!("500.00");
        row
    };
    let first = receipt("FIRST", "SPLIT-E1");
    let second = receipt("SECOND", "SPLIT");

    if fill_first {
        let mut fill = first.clone();
        fill["status"] = json!("filled");
        fill["filled_qty"] = json!("1");
        update(&mut socket, "fill", &fill).await;
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
        ));
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Order(OrderEventAny::Filled(_)))
        ));
    } else {
        update(&mut socket, "new", &first).await;
    }

    second_reply.send(second.clone()).unwrap();
    assert_deletes(&mut deleted, expected).await;
    first_reply.send(first).unwrap();
    update(&mut socket, "new", &second).await;
    assert_deletes(&mut deleted, &[]).await;
    client.disconnect().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn batch_attempts_later_orders_after_a_missing_order() {
    let (app, mut deleted) = cancel_api();
    let cache = Rc::new(RefCell::new(Cache::default()));
    let command = cancel_all();
    let order = startup::accepted_order(
        command.trader_id,
        command.strategy_id,
        "ALPACA-001".into(),
        command.instrument_id,
        "OTHER",
        OrderSide::Buy,
    );
    cache
        .borrow_mut()
        .add_order(order, None, command.client_id, false)
        .unwrap();
    let (mut client, _socket, mut events, server) =
        connect(app, cache, CancellationToken::new()).await;
    let cancel = |id: &str| {
        CancelOrder::new(
            command.trader_id,
            command.client_id,
            command.strategy_id,
            command.instrument_id,
            id.into(),
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        )
    };
    let last = cancel("OTHER");
    let cause = last.command_id;
    let batch = BatchCancelOrders::new(
        command.trader_id,
        command.client_id,
        command.strategy_id,
        command.instrument_id,
        vec![cancel("MISSING"), cancel("MISSING-2"), last],
        command.command_id,
        0.into(),
        None,
        None,
    );

    let e = client.batch_cancel_orders(batch).unwrap_err();
    assert_eq!(
        e.downcast_ref::<OrderLookupError>(),
        Some(&OrderLookupError::not_found("MISSING".into()))
    );
    assert_deletes(&mut deleted, &["OTHER"]).await;
    let rejected = cancel_rejection(&mut events).await;
    assert_eq!(rejected.causation_id, Some(cause));
    client.disconnect().await.unwrap();
    server.abort();
}
