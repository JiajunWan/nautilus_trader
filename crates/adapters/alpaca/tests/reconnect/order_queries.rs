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

use nautilus_common::actor::registry::ActorEntry;
use nautilus_live::testing::ExecutionHarness;
use nautilus_model::{
    enums::PositionSide,
    events::{OrderEventType, order::spec::OrderReleasedSpec},
    identifiers::new_generic_spread_id,
    instruments::stubs::{option_contract_appl, option_spread},
};
use nautilus_trading::Strategy;

use super::*;

fn closed_order(row: Value) -> axum::routing::MethodRouter {
    get(async move |Query(q): Query<HashMap<String, String>>| {
        Json(if q["status"] == "all" {
            vec![row]
        } else {
            Vec::new()
        })
    })
}

#[tokio::test]
async fn order_query_reports_cancellation_while_private_stream_reconnects() {
    let mut row = order("TARGET", false);
    row["status"] = json!("canceled");
    row["qty"] = json!("2");
    let app = periodic_broker(json!([]))
        .route("/v2/orders", closed_order(row.clone()))
        .route("/v2/orders/TARGET", get(async move || Json(row)));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let local = startup::accepted_order(
        "TEST-001".into(),
        "PERIODIC-001".into(),
        "ALPACA-001".into(),
        cache_spy(&cache),
        "TARGET",
        OrderSide::Buy,
    );
    let query = QueryOrder::new(
        local.trader_id(),
        Some("ALPACA".into()),
        local.strategy_id(),
        local.instrument_id(),
        local.client_order_id(),
        local.venue_order_id(),
        UUID4::new(),
        0.into(),
        None,
        None,
    );
    cache
        .borrow_mut()
        .add_order(local, None, query.client_id, false)
        .unwrap();
    let (mut client, socket, mut events, server) =
        connect(app, cache, CancellationToken::new()).await;
    drop(socket);
    wait_until_async(|| async { !client.is_connected() }, Duration::from_secs(2)).await;

    client.query_order(query).unwrap();
    let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("Missing REST order report during reconnect");
    assert!(
        matches!(event, Some(ExecutionEvent::Report(ExecutionReport::Order(report)))
        if report.venue_order_id.as_str() == "TARGET" && report.order_status == OrderStatus::Canceled)
    );
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::query(true)]
#[case::reconnect(false)]
#[tokio::test]
async fn first_cancel_confirmation_recovers_acceptance(#[case] query: bool) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let checks = LiveExecutionEngineConfig {
        reconciliation: false,
        inflight_check_interval_ms: 0,
        open_check_interval_secs: None,
        ..Default::default()
    };
    let (mut node, _, mut events) = periodic_node(&http, &ws, strategy, checks);
    let cache = node.kernel().cache();
    let id = ClientOrderId::from("LOCAL");
    let local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(node.kernel().trader_id())
        .strategy_id(strategy)
        .instrument_id(cache_spy(&cache))
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    let now = get_atomic_clock_realtime().get_time_ns();
    let mut row = order("BROKER", false);
    row["client_order_id"] = json!(id.as_str());
    row["type"] = json!("limit");
    row["limit_price"] = json!("500.00");
    row["status"] = json!("canceled");
    row["submitted_at"] = json!(now.to_rfc3339());
    row["updated_at"] = json!((now + DurationNanos::from_millis(1)).to_rfc3339());
    let mut receipt = row.clone();
    receipt["status"] = json!("pending_new");
    let (delete, mut deleted) = mpsc::unbounded_channel();
    let app = periodic_broker(json!([]))
        .route(
            "/v2/orders",
            closed_order(row.clone()).post(async move || Json(receipt)),
        )
        .route(
            "/v2/orders:by_client_order_id",
            get(async move || Json(row)),
        )
        .route(
            "/v2/orders/BROKER",
            axum::routing::delete(async move || {
                delete.send(()).unwrap();
                StatusCode::NO_CONTENT
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let broker = async {
        let mut socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let actor = ActorEntry::<OrderObserver>::find(&strategy.inner()).unwrap();
        actor
            .step(|s| {
                s.submit_order(local, None, Some("ALPACA".into()), None)
                    .unwrap();
            })
            .unwrap();
        wait_until_async(
            || async {
                cache
                    .borrow()
                    .order_ref(&id)
                    .is_some_and(|o| o.status() == OrderStatus::Submitted)
            },
            Duration::from_secs(2),
        )
        .await;
        actor
            .step(|s| s.cancel_order(id, None, None).unwrap())
            .unwrap();
        deleted.recv().await.unwrap();
        if query {
            let pending = cache.borrow().order_owned(&id).unwrap();
            actor
                .step(|s| s.query_order(&pending, None, None).unwrap())
                .unwrap();
        } else {
            drop(socket);
            socket = accept_private(&ws).await;
        }
        assert_eq!(
            events.cancels.recv().await.unwrap().venue_order_id,
            Some("BROKER".into())
        );
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    result.unwrap();
    let current = cache.borrow().order_owned(&id).unwrap();
    assert_eq!(current.status(), OrderStatus::Canceled);
    assert_eq!(current.venue_order_id(), Some("BROKER".into()));
    assert_eq!(current.ts_accepted(), Some(now));
    assert_eq!(
        current
            .events()
            .iter()
            .map(|e| e.event_type())
            .collect::<Vec<_>>(),
        [
            OrderEventType::Initialized,
            OrderEventType::Submitted,
            OrderEventType::PendingCancel,
            OrderEventType::Accepted,
            OrderEventType::Canceled,
        ]
    );
    node.dispose();
    server.abort();
}

fn partial_order(now: UnixNanos) -> Value {
    let mut row = order("TARGET", false);
    row["qty"] = json!("2");
    row["status"] = json!("partially_filled");
    row["filled_qty"] = json!("1");
    row["filled_avg_price"] = json!("500");
    row["created_at"] = json!(now.to_rfc3339());
    row
}

fn execution(now: UnixNanos, n: u64) -> Value {
    json!({
        "id": format!("trade-{n}"), "order_id": "TARGET", "symbol": "SPY",
        "side": "buy", "qty": "1", "cum_qty": n.to_string(), "price": "500",
        "transaction_time": (now + DurationNanos::from_millis(n)).to_rfc3339()
    })
}

#[tokio::test]
async fn reconnect_reports_partial_status_only_after_cancel_rejection() {
    let harness = ExecutionHarness::new(
        "TEST-001".into(),
        "ALPACA".into(),
        "ALPACA-001".into(),
        InstrumentAny::Equity(Equity {
            id: "SPY.ALPACA".into(),
            raw_symbol: "SPY".into(),
            ..equity_aapl()
        }),
    );
    let local = startup::accepted_order(
        harness.trader_id(),
        "PERIODIC-001".into(),
        harness.account_id(),
        harness.instrument_id(),
        "TARGET",
        OrderSide::Buy,
    );
    let id = local.client_order_id();
    let cache = harness.cache();
    cache
        .borrow_mut()
        .add_order(local.clone(), None, Some(harness.client_id()), false)
        .unwrap();
    harness.mark_pending_cancel(&local, Some(UUID4::new()));
    let now = get_atomic_clock_realtime().get_time_ns();
    let row = partial_order(now);
    let detail = row.clone();
    let app = periodic_broker(json!([]))
        .route("/v2/orders", closed_order(row.clone()))
        .route("/v2/orders/TARGET", get(async move || Json(detail)))
        .route(
            "/v2/account/activities/FILL",
            get(async move || Json(vec![execution(now, 1)])),
        );
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, socket, mut events, server) =
        connect_with_listener(app, cache.clone(), CancellationToken::new(), &ws).await;
    let query = GenerateOrderStatusReport::new(
        UUID4::new(),
        0.into(),
        Some(local.instrument_id()),
        Some(id),
        local.venue_order_id(),
        None,
        None,
    );
    let report = client
        .generate_order_status_report(&query)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.order_status, OrderStatus::PartiallyFilled);

    tokio::time::timeout(Duration::from_secs(10), async {
        drop(socket);
        let mut socket = accept_private(&ws).await;
        let Some(ExecutionEvent::Report(ExecutionReport::Fill(fill))) = events.recv().await else {
            panic!("Expected a standalone fill during cancellation");
        };
        harness
            .exec_engine()
            .borrow_mut()
            .reconcile_fill_report(&fill);
        let current = || cache.borrow().order_owned(&id).unwrap();
        assert_eq!(current().filled_qty(), Quantity::from(1));
        assert_eq!(current().status(), OrderStatus::PendingCancel);
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Account(_))
        ));

        cancels::update(&mut socket, "order_cancel_rejected", &row).await;
        let Some(ExecutionEvent::Order(event @ OrderEventAny::CancelRejected(_))) =
            events.recv().await
        else {
            panic!("Expected a broker cancel rejection");
        };
        harness.exec_engine().borrow_mut().process(&event);
        assert_eq!(current().status(), OrderStatus::PartiallyFilled);
        drop(socket);
        let _socket = accept_private(&ws).await;
        assert!(matches!(events.recv().await,
            Some(ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)))
            if report.order_status == OrderStatus::PartiallyFilled && fills.is_empty()
        ));
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
    server.abort();
}

#[rstest]
#[case::pending(false, false)]
#[case::cancel_pending(true, false)]
#[case::timed_out(false, true)]
#[tokio::test]
async fn original_fill_settles_upsize_without_a_query(#[case] cancel: bool, #[case] timeout: bool) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let checks = LiveExecutionEngineConfig {
        reconciliation: false,
        inflight_check_interval_ms: if timeout { 50 } else { 0 },
        inflight_check_threshold_ms: 100,
        inflight_check_retries: 1,
        ..Default::default()
    };
    let (mut node, account, mut events) = periodic_node(&http, &ws, strategy, checks);
    let cache = node.kernel().cache();
    let id = ClientOrderId::from("TARGET");
    let venue = VenueOrderId::from("ORIGINAL");
    let local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(node.kernel().trader_id())
        .strategy_id(strategy)
        .instrument_id(cache_spy(&cache))
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("500.00"))
        .build();
    cache_accepted_order(&cache, local, account, venue, TS.parse().unwrap());

    let (patches, mut patched) = mpsc::unbounded_channel();
    let app = periodic_broker(json!([]))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders/ORIGINAL",
            axum::routing::patch(async move |Json(body): Json<Value>| {
                let mut next = order("NEXT", false);
                next["client_order_id"] = body["client_order_id"].clone();
                next["type"] = json!("limit");
                next["limit_price"] = body["limit_price"].clone();
                next["qty"] = body["qty"].clone();
                next["replaces"] = json!("ORIGINAL");
                next["status"] = json!("pending_new");
                patches.send(next.clone()).unwrap();
                Json(next)
            }),
        );

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let fixture = async {
        let mut socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let actor = ActorEntry::<OrderObserver>::find(&strategy.inner()).unwrap();
        actor
            .step(|s| {
                s.modify_order(id, Some(Quantity::from(2)), None, None, None, None)
                    .unwrap();
            })
            .unwrap();
        let mut next = patched.recv().await.unwrap();
        assert_eq!(next["qty"], "2");
        let current = || cache.borrow().order_owned(&id).unwrap();

        if cancel {
            actor
                .step(|s| s.cancel_order(id, None, None).unwrap())
                .unwrap();
            wait_until_async(
                || async { current().has_pending_cancel_command() },
                Duration::from_secs(2),
            )
            .await;
        }

        if timeout {
            wait_until_async(
                || async { current().has_pending_quantity_upsizes() },
                Duration::from_secs(2),
            )
            .await;
        }

        let mut original = order(venue.as_str(), true);
        original["client_order_id"] = json!(id.as_str());
        original["type"] = json!("limit");
        original["limit_price"] = json!("500.00");

        if cancel {
            original["replaced_by"] = json!("NEXT");
        }

        cancels::update(&mut socket, "fill", &original).await;
        let fill = events.fills.recv().await.unwrap();
        assert_eq!(fill.venue_order_id, venue);
        assert!(!fill.reconciliation);
        wait_until_async(|| async { current().is_closed() }, Duration::from_secs(2)).await;
        next["status"] = json!("rejected");
        cancels::update(&mut socket, "order_replace_rejected", &next).await;
        cancels::update(&mut socket, "fill", &original).await;

        // Wait for the stream to consume both the late rejection and the duplicate fill
        let marker = order("AFTER-REPLAY", false);
        cancels::update(&mut socket, "new", &marker).await;
        wait_until_async(
            || async { cache.borrow().order_ref(&"AFTER-REPLAY".into()).is_some() },
            Duration::from_secs(2),
        )
        .await;
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    result.unwrap();
    let cached = cache.borrow().order_owned(&id).unwrap();
    assert_eq!(cached.status(), OrderStatus::Filled);
    assert_eq!(cached.venue_order_id(), Some(venue));
    assert_eq!(cached.quantity(), Quantity::from(1));
    assert_eq!(cached.filled_qty(), Quantity::from(1));
    assert_eq!(cached.pending_fill_quantity_limit(), Quantity::from(1));
    assert!(
        matches!(cached.last_event(), OrderEventAny::Updated(e) if e.reconciliation && e.causation_id.is_none())
    );
    assert!(events.fills.try_recv().is_err());
    {
        let cache = cache.borrow();
        let positions = cache.positions_open(None, None, None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].quantity, Quantity::from(1));
    }
    node.dispose();
    server.abort();
}

#[rstest]
#[case::cancel(StatusCode::NO_CONTENT, "canceled", OrderStatus::Canceled)]
#[case::fill(StatusCode::NO_CONTENT, "filled", OrderStatus::Filled)]
#[case::timeout(
    StatusCode::GATEWAY_TIMEOUT,
    "partially_filled",
    OrderStatus::PartiallyFilled
)]
#[tokio::test]
async fn replacement_and_partial_fill_preserve_cancel_queries(
    #[case] delete_status: StatusCode,
    #[case] status: &'static str,
    #[case] expected: OrderStatus,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let checks = LiveExecutionEngineConfig {
        reconciliation: false,
        inflight_check_interval_ms: 50,
        inflight_check_threshold_ms: 200,
        inflight_check_retries: 5,
        ..Default::default()
    };
    let (mut node, account, mut events) = periodic_node(&http, &ws, strategy, checks);
    let cache = node.kernel().cache();
    let id = ClientOrderId::from("TARGET");
    let now = get_atomic_clock_realtime().get_time_ns();
    let local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(node.kernel().trader_id())
        .strategy_id(strategy)
        .instrument_id(cache_spy(&cache))
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(2))
        .price(Price::from("499.00"))
        .build();
    cache_accepted_order(&cache, local, account, "ORIGINAL".into(), now);

    let (patches, mut patched) = mpsc::unbounded_channel();
    let (deletes, mut deleted) = mpsc::unbounded_channel();
    let (queries, mut queried) = mpsc::unbounded_channel::<oneshot::Sender<Value>>();
    let filled = Arc::new(AtomicBool::new(false));
    let complete = filled.clone();
    let app = periodic_broker(json!([]))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders/ORIGINAL",
            get(async move || {
                let mut original = order("ORIGINAL", false);
                original["client_order_id"] = json!("TARGET");
                original["type"] = json!("limit");
                original["limit_price"] = json!("499.00");
                original["qty"] = json!("2");
                original["status"] = json!("replaced");
                original["replaced_by"] = json!("TARGET");
                original["created_at"] = json!(now.to_rfc3339());
                Json(original)
            })
            .patch(async move |Json(body): Json<Value>| {
                let mut successor = order("TARGET", false);
                successor["client_order_id"] = body["client_order_id"].clone();
                successor["type"] = json!("limit");
                successor["limit_price"] = body["limit_price"].clone();
                successor["qty"] = json!("2");
                successor["replaces"] = json!("ORIGINAL");
                successor["created_at"] = json!(now.to_rfc3339());
                hold_response(&patches, successor.clone()).await;
                Json(successor)
            }),
        )
        .route(
            "/v2/orders/TARGET",
            get(async move || {
                let (tx, rx) = oneshot::channel();
                queries.send(tx).unwrap();
                Json(rx.await.unwrap())
            })
            .delete(async move || {
                deletes.send(()).unwrap();
                delete_status
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert_eq!(q["order_id"], "TARGET");
                let qty = if complete.load(Ordering::SeqCst) {
                    2
                } else {
                    1
                };
                Json((1..=qty).map(|n| execution(now, n)).collect::<Vec<_>>())
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let fixture = async {
        let socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let actor = ActorEntry::<OrderObserver>::find(&strategy.inner()).unwrap();
        let cancel = || {
            actor
                .step(|s| s.cancel_order(id, None, None).unwrap())
                .unwrap();
        };
        actor
            .step(|s| {
                s.modify_order(id, None, Some(Price::from("500.00")), None, None, None)
                    .unwrap();
            })
            .unwrap();
        let (mut row, confirm) = patched.recv().await.unwrap();
        cancel();
        let current = || cache.borrow().order_owned(&id).unwrap();
        wait_until_async(
            || async { current().has_pending_cancel_command() },
            Duration::from_secs(2),
        )
        .await;
        confirm.send(()).unwrap();
        deleted.recv().await.unwrap();
        row["status"] = json!("partially_filled");
        row["filled_qty"] = json!("1");
        row["filled_avg_price"] = json!("500");
        queried.recv().await.unwrap().send(row.clone()).unwrap();
        assert_eq!(
            events.fills.recv().await.unwrap().last_qty,
            Quantity::from(1)
        );
        assert_eq!(current().venue_order_id(), Some("TARGET".into()));
        assert_eq!(current().price(), Some(Price::from("500.00")));
        assert_eq!(current().status(), OrderStatus::PendingCancel);

        // Repeated partial snapshots must allow another lookup without another DELETE
        queried.recv().await.unwrap().send(row.clone()).unwrap();
        let reply = queried.recv().await.unwrap();
        assert!(deleted.try_recv().is_err());
        row["status"] = json!(status);
        if expected == OrderStatus::Filled {
            filled.store(true, Ordering::SeqCst);
            row["filled_qty"] = json!("2");
            row["filled_at"] = json!(get_atomic_clock_realtime().get_time_ns().to_rfc3339());
        }
        reply.send(row.clone()).unwrap();
        if expected == OrderStatus::PartiallyFilled {
            queried.recv().await.unwrap().send(row.clone()).unwrap();
        }
        wait_until_async(
            || async { current().status() == expected },
            Duration::from_secs(3),
        )
        .await;
        assert!(!current().has_pending_cancel_command());
        assert!(deleted.try_recv().is_err());
        if expected == OrderStatus::PartiallyFilled {
            assert!(
                matches!(current().last_event(), OrderEventAny::CancelRejected(e)
                if e.reconciliation && e.reason == "INFLIGHT_TIMEOUT")
            );
            cancel();
            deleted.recv().await.unwrap();
            row["status"] = json!("canceled");
            queried.recv().await.unwrap().send(row).unwrap();
        }
        if expected == OrderStatus::Filled {
            assert_eq!(
                events.fills.recv().await.unwrap().last_qty,
                Quantity::from(1)
            );
        } else {
            assert_eq!(events.cancels.recv().await.unwrap().client_order_id, id);
        }
        assert!(events.fills.try_recv().is_err());
        assert!(deleted.try_recv().is_err());
        let qty = Quantity::from(if expected == OrderStatus::Filled {
            2
        } else {
            1
        });
        assert_eq!(current().filled_qty(), qty);
        let cache = cache.borrow();
        let positions = cache.positions_open(None, None, None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].quantity, qty);
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    result.unwrap();
    node.dispose();
    server.abort();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Completion {
    Retry,
    Stream,
    Reconnect,
    AmbiguousSubmit,
    Released,
}

#[rstest]
#[case::cancel_after_partial("canceled", OrderStatus::Canceled, Completion::Retry)]
#[case::expired_after_partial("expired", OrderStatus::Expired, Completion::Retry)]
#[case::filled("filled", OrderStatus::Filled, Completion::Retry)]
#[case::released_list_member("filled", OrderStatus::Filled, Completion::Released)]
#[case::ambiguous_submit(
    "partially_filled",
    OrderStatus::PartiallyFilled,
    Completion::AmbiguousSubmit
)]
#[case::stream_first("canceled", OrderStatus::Canceled, Completion::Stream)]
#[case::new_connection("canceled", OrderStatus::Canceled, Completion::Reconnect)]
#[tokio::test]
async fn first_order_query_recovers_delayed_fills(
    #[case] status: &'static str,
    #[case] expected: OrderStatus,
    #[case] completion: Completion,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let checks = LiveExecutionEngineConfig {
        reconciliation: false,
        inflight_check_interval_ms: 50,
        inflight_check_threshold_ms: 150,
        open_check_interval_secs: None,
        ..LiveExecutionEngineConfig::default()
    };
    let (mut node, _, mut events) = periodic_node(&http, &ws, strategy, checks);
    let cache = node.kernel().cache();
    let id = ClientOrderId::from("TARGET");
    let qty = if status == "filled" { 2 } else { 3 };
    let mut local = OrderTestBuilder::new(OrderType::Market)
        .trader_id("TRADER-001".into())
        .instrument_id(cache_spy(&cache))
        .strategy_id(strategy)
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(qty))
        .build();
    let now = get_atomic_clock_realtime().get_time_ns();
    let mut receipt = order("VENUE", false);
    receipt["client_order_id"] = json!(id.as_str());
    receipt["status"] = json!("pending_new");
    receipt["qty"] = json!(qty.to_string());
    receipt["created_at"] = json!(now.to_rfc3339());
    let mut row = receipt.clone();
    row["status"] = json!(status);
    row["filled_qty"] = json!("2");
    row["filled_avg_price"] = json!("501");
    let mut update = row.clone();
    update["status"] = json!("partially_filled");
    let frame = json!({"stream":"trade_updates","data":{
        "event":"partial_fill", "order":update, "qty":"1", "price":"502",
        "timestamp":(now + DurationNanos::from_millis(2)).to_rfc3339()
    }});
    let reads = Arc::new(AtomicUsize::new(0));
    let fill_reads = reads.clone();
    let (held, mut waiting) = mpsc::unbounded_channel();
    let app = periodic_broker(json!([]))
        .route(
            "/v2/orders",
            closed_order(row.clone()).post(async move || {
                if completion == Completion::AmbiguousSubmit {
                    return (
                        StatusCode::GATEWAY_TIMEOUT,
                        Json(json!({"message":"timed out"})),
                    );
                }
                (StatusCode::OK, Json(receipt))
            }),
        )
        .route(
            "/v2/orders:by_client_order_id",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert_eq!(q["client_order_id"], id.as_str());
                Json(row)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                let fill = |n: u64, price| {
                    json!({
                        "id":format!("trade-{n}"), "order_id":"VENUE", "symbol":"SPY",
                        "side":"buy", "qty":"1", "cum_qty":n.to_string(), "price":price,
                        "transaction_time":(now + DurationNanos::from_millis(n)).to_rfc3339()
                    })
                };

                if !q.contains_key("order_id") {
                    assert_eq!(completion, Completion::Reconnect);
                    return Json(vec![fill(1, "500"), fill(2, "502")]);
                }
                assert_eq!(q["order_id"], "VENUE");
                let mut rows = vec![fill(1, "500")];

                if fill_reads.fetch_add(1, Ordering::SeqCst) > 0 {
                    hold_response(&held, ()).await;
                    let price = if completion == Completion::Reconnect {
                        "499"
                    } else {
                        "502"
                    };
                    rows.push(fill(2, price));
                }
                Json(rows)
            }),
        );

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let fixture = async {
        let mut socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;

        // The emulator releases each order separately and keeps its local list ID
        if completion == Completion::Released {
            local.set_order_list_id("OL-EMULATOR-001".into());
            let released = OrderReleasedSpec::builder()
                .trader_id(local.trader_id())
                .strategy_id(strategy)
                .instrument_id(local.instrument_id())
                .client_order_id(id)
                .build();
            local.apply(OrderEventAny::Released(released)).unwrap();
            cache
                .borrow_mut()
                .add_order(local.clone(), None, Some("ALPACA".into()), false)
                .unwrap();
        }
        let submit = SubmitOrder::from_order(
            &local,
            local.trader_id(),
            Some("ALPACA".into()),
            None,
            UUID4::new(),
            now,
        );
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::SubmitOrder(submit),
        );
        let first = events.fills.recv().await.unwrap();
        assert_eq!(first.last_px, Price::from("500"));
        let ((), release) = waiting.recv().await.unwrap();
        {
            let cache = cache.borrow();
            let order = cache.order(&id).unwrap();
            assert_eq!(order.status(), OrderStatus::PartiallyFilled);
            assert_eq!(order.filled_qty(), Quantity::from(1));
            assert_eq!(order.venue_order_id(), Some("VENUE".into()));
        }
        let delayed = match completion {
            Completion::Stream => {
                socket.send(Message::text(frame.to_string())).await.unwrap();
                Some(release)
            }
            Completion::Reconnect => {
                drop(socket);
                socket = accept_async(ws.accept().await.unwrap().0).await.unwrap();
                let _ = release.send(());
                acknowledge_private(&mut socket).await;
                None
            }
            _ => {
                release.send(()).unwrap();
                None
            }
        };
        let last = events.fills.recv().await.unwrap();
        assert_eq!(last.last_px, Price::from("502"));

        if let Some(delayed) = delayed {
            let _ = delayed.send(());
        }

        if status == "canceled" {
            assert_eq!(events.cancels.recv().await.unwrap().client_order_id, id);
        }
        wait_until_async(
            || async { cache.borrow().order(&id).unwrap().status() == expected },
            Duration::from_secs(2),
        )
        .await;
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(9), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    result.unwrap();
    {
        let cache = cache.borrow();
        let order = cache.order(&id).unwrap();
        let sequence: Vec<_> = order.events().iter().map(|e| e.event_type()).collect();
        let mut expected_events = vec![OrderEventType::Initialized];
        if completion == Completion::Released {
            expected_events.push(OrderEventType::Released);
        }
        expected_events.extend([
            OrderEventType::Submitted,
            OrderEventType::Accepted,
            OrderEventType::Filled,
            OrderEventType::Filled,
        ]);

        if status == "canceled" {
            expected_events.push(OrderEventType::Canceled);
        } else if status == "expired" {
            expected_events.push(OrderEventType::Expired);
        }
        assert_eq!(sequence, expected_events);
        assert_eq!(order.filled_qty(), Quantity::from(2));
        let positions = cache.positions_open(None, Some(&local.instrument_id()), None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].quantity, Quantity::from(2));
    }
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    node.dispose();
    server.abort();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ComboQuery {
    Command,
    MissingPrice,
    Targeted,
    Bulk,
    ParentReference,
}

#[rstest]
#[tokio::test]
async fn order_query_books_each_leg_before_the_combo(
    #[values(
        ComboQuery::Command,
        ComboQuery::MissingPrice,
        ComboQuery::Targeted,
        ComboQuery::Bulk,
        ComboQuery::ParentReference
    )]
    query: ComboQuery,
) {
    let command = matches!(query, ComboQuery::Command | ComboQuery::MissingPrice);
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let (mut node, account, mut events) = periodic_node(
        &http,
        &ws,
        strategy,
        LiveExecutionEngineConfig {
            reconciliation: false,
            open_check_interval_secs: (!command).then_some(0.1),
            open_check_open_only: query == ComboQuery::Targeted,
            ..open_order_checks(0)
        },
    );
    let cache = node.kernel().cache();
    let long = InstrumentId::from("SPY261218C00600000.ALPACA");
    let short = InstrumentId::from("SPY261218C00601000.ALPACA");
    let spread = new_generic_spread_id(&[(long, 1), (short, -1)]).unwrap();
    for (id, strike) in [(long, "600"), (short, "601")] {
        let mut contract = option_contract_appl();
        contract.id = id;
        contract.underlying = "SPY".into();
        contract.raw_symbol = id.symbol;
        contract.strike_price = Price::from(strike);
        cache.borrow_mut().add_instrument(contract.into()).unwrap();
    }
    let mut definition = option_spread();
    definition.id = spread;
    cache
        .borrow_mut()
        .add_instrument(definition.into())
        .unwrap();
    let id = ClientOrderId::from("spread");
    let trader = TraderId::from("TRADER-001");
    let mut local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(spread)
        .client_order_id(id)
        .strategy_id(strategy)
        .side(OrderSide::Buy)
        .time_in_force(TimeInForce::Day)
        .price(Price::from("0.55"))
        .quantity(Quantity::from(1))
        .build();
    let now = get_atomic_clock_realtime().get_time_ns();

    if command {
        local
            .apply(TestOrderEventStubs::submitted(&local, account))
            .unwrap();
        cache
            .borrow_mut()
            .add_order(local, None, Some("ALPACA".into()), false)
            .unwrap();
    } else {
        cache_accepted_order(&cache, local, account, "combo".into(), now);
    }
    let mut fixture: Value =
        serde_json::from_str(include_str!("../../test_data/mleg_order_reference.json")).unwrap();
    let mut filled = fixture["detail"].take();
    filled["updated_at"] = json!(now.to_rfc3339());
    filled["legs"].as_array_mut().unwrap().reverse();
    let mut first = if query == ComboQuery::ParentReference {
        fixture["listed"].take()
    } else {
        filled.clone()
    };
    if query == ComboQuery::MissingPrice {
        first["legs"][0]["filled_avg_price"] = Value::Null;
    }
    let app = periodic_broker(json!([]))
        .route("/v2/orders", closed_order(first.clone()))
        .route(
            "/v2/orders:by_client_order_id",
            get(async move || Json(first)),
        )
        .route(
            "/v2/orders/combo",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert_eq!(q["nested"], "true");
                Json(filled)
            }),
        );

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let fixture = async {
        let socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;

        if command {
            let cmd = QueryOrder::new(
                trader,
                Some("ALPACA".into()),
                strategy,
                spread,
                id,
                None,
                UUID4::new(),
                now,
                None,
                None,
            );
            msgbus::send_trading_command(
                MessagingSwitchboard::exec_engine_queue_execute(),
                TradingCommand::QueryOrder(cmd),
            );
        }

        for (instrument, price) in [(long, "1.54"), (short, "1.02"), (spread, "0.52")] {
            let fill = events.fills.recv().await.unwrap();
            assert_eq!(fill.instrument_id, instrument);
            assert_eq!(fill.last_px, Price::from(price));
            assert_eq!(fill.last_qty, Quantity::from(1));
        }
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    result.unwrap();
    {
        let cache = cache.borrow();
        let parent = cache.order(&id).unwrap();
        assert_eq!(parent.status(), OrderStatus::Filled);
        assert_eq!(parent.trade_ids().len(), 1);

        for (instrument, side) in [(long, PositionSide::Long), (short, PositionSide::Short)] {
            let positions = cache.positions_open(None, Some(&instrument), None, None, None);
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].side, side);
            assert_eq!(positions[0].quantity, Quantity::from(1));
        }
        assert!(events.fills.try_recv().is_err());
    }
    node.dispose();
    server.abort();
}
