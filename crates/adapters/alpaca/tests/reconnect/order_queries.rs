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

use nautilus_model::{
    enums::PositionSide,
    events::{OrderEventType, order::spec::OrderReleasedSpec},
    identifiers::new_generic_spread_id,
    instruments::stubs::{option_contract_appl, option_spread},
};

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
