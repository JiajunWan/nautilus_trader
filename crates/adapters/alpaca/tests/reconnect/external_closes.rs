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

//! Recovery of external orders first seen after they closed.

use nautilus_alpaca::factories::AlpacaExecutionClientFactory;
use nautilus_common::{actor::DataActor, testing::wait_until_async};
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
};
use nautilus_model::{
    events::OrderEventType,
    identifiers::StrategyId,
    instruments::{
        InstrumentAny,
        stubs::{equity_aapl, option_contract_appl},
    },
    reports::OrderStatusReport,
};
use nautilus_trading::{StrategyConfig, StrategyCore, nautilus_strategy};
use rust_decimal::Decimal;

use super::{startup::accept_order, *};

#[derive(Debug)]
struct CloseObserver {
    core: StrategyCore,
    claim: Option<InstrumentId>,
    events: Rc<RefCell<Vec<OrderEventType>>>,
}

nautilus_strategy!(CloseObserver, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        self.claim.map(|id| vec![id])
    }

    fn on_order_event(&mut self, event: OrderEventAny) {
        if !matches!(event, OrderEventAny::Initialized(_)) {
            self.events.borrow_mut().push(event.event_type());
        }
    }
});

impl DataActor for CloseObserver {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Snapshot,
    IncompleteSnapshot,
    Live,
    Stream,
    Filtered,
}

fn close_row(symbol: &str, class: &str, event: &str, now: UnixNanos) -> Value {
    json!({
        "id":"EXT-UUID", "client_order_id":"MANUAL", "symbol":symbol, "asset_class":class,
        "type":"limit", "limit_price":"12.00", "side":"buy", "time_in_force":"day",
        "qty":"5", "filled_qty":"2", "filled_avg_price":"11.50", "status":event,
        "created_at":(now - DurationNanos::from_secs(2)).to_rfc3339(),
        "updated_at":now.to_rfc3339()
    })
}

fn close_frame(row: &Value) -> Message {
    Message::text(
        json!({"stream":"trade_updates","data":{
            "event":row["status"], "timestamp":row["updated_at"], "order":row
        }})
        .to_string(),
    )
}

fn fill_frame(row: &Value, activity: &Value) -> Message {
    let mut partial = row.clone();
    partial["status"] = json!("partially_filled");
    partial["filled_qty"] = activity["cum_qty"].clone();
    partial["updated_at"] = activity["transaction_time"].clone();
    Message::text(
        json!({"stream":"trade_updates","data":{
            "event":"partial_fill", "timestamp":partial["updated_at"], "order":partial,
            "qty":activity["qty"], "price":activity["price"]
        }})
        .to_string(),
    )
}

fn activities(symbol: &str, now: UnixNanos) -> [Value; 2] {
    let trade = |cum, price, millis| {
        json!({
            "id":format!("trade-{cum}"), "order_id":"EXT-UUID", "symbol":symbol, "side":"buy",
            "qty":"1", "cum_qty":cum, "price":price,
            "transaction_time":(now - DurationNanos::from_millis(millis)).to_rfc3339()
        })
    };
    [trade("1", "11.00", 2), trade("2", "12.00", 1)]
}

type FillReads = mpsc::UnboundedReceiver<(Option<String>, oneshot::Sender<Vec<Value>>)>;

fn broker_api(snapshot: Value) -> (Router, FillReads) {
    let (requests, reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let rows = if q["status"] == "open" {
                    json!([])
                } else {
                    json!([snapshot])
                };
                async move { Json(rows) }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let (reply, response) = oneshot::channel::<Vec<Value>>();
                requests.send((q.get("order_id").cloned(), reply)).unwrap();
                async move { Json(response.await.unwrap_or_default()) }
            }),
        );
    (app, reads)
}

fn node_builder(http: &TcpListener, ws: &TcpListener) -> LiveNodeBuilder {
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture".into())
        .api_secret("fixture".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .add_exec_client(
        Some("ALPACA".into()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config),
    )
    .unwrap()
}

#[rstest]
#[case::filled("filled", OrderStatus::Filled)]
#[case::canceled("canceled", OrderStatus::Canceled)]
#[case::expired("expired", OrderStatus::Expired)]
#[tokio::test]
async fn startup_recovers_external_order_filled_across_lookback(
    #[case] status: &'static str,
    #[case] expected: OrderStatus,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed = get_atomic_clock_realtime().get_time_ns() - DurationNanos::from_secs(60);
    let mut row = close_row("AAPL", "us_equity", status, closed);
    row["created_at"] = json!((closed - DurationNanos::from_secs(900)).to_rfc3339());
    let [mut first, last] = activities("AAPL", closed);
    first["transaction_time"] = json!((closed - DurationNanos::from_secs(600)).to_rfc3339());

    if expected == OrderStatus::Filled {
        row["qty"] = json!("2");
        row["filled_at"] = last["transaction_time"].clone();
    }

    let (tx, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/account", get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }))
        .route("/v2/assets/AAPL", get(|| async { Json(json!({
            "symbol":"AAPL","class":"us_equity","exchange":"NASDAQ","status":"active",
            "tradable":true,"fractionable":true
        })) }))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/orders/EXT-UUID", get(async move || Json(row)))
        .route("/v2/account/activities/FILL", get(move |Query(q): Query<HashMap<String, String>>| async move {
            let scoped = q.contains_key("order_id");
            tx.send(q).unwrap();
            Json(if scoped { vec![last, first] } else { vec![last] })
        }))
        .route("/v2/positions", get(|| async { Json(json!([{
            "symbol":"AAPL","asset_class":"us_equity","side":"long","qty":"2","avg_entry_price":"11.50"
        }])) }));
    let builder = node_builder(&http, &ws);

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut node = builder
        .with_reconciliation_lookback_mins(5)
        .build()
        .unwrap();
    let strategy = StrategyId::from("CLAIM-001");
    node.register_external_order_claims(strategy, &["AAPL.ALPACA".into()])
        .unwrap();
    let cache = node.kernel().cache();
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.start(), accept_private(&ws))
    })
    .await
    .unwrap();
    result.unwrap();
    {
        let cache = cache.borrow();
        let order = cache.order_ref(&ClientOrderId::from("MANUAL")).unwrap();
        assert_eq!(order.strategy_id(), strategy);
        assert_eq!(order.status(), expected);
        assert_eq!(order.filled_qty(), Quantity::from(2));
        assert_eq!(order.trade_ids().len(), 2);
        assert_eq!(order.avg_px(), Some(Decimal::new(115, 1)));
        assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
        let positions = cache.positions_open(None, None, None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].quantity, order.filled_qty());
        assert_eq!(positions[0].trade_ids.len(), 2);
    }
    assert!(reads.try_recv().unwrap().contains_key("after"));
    let lookup = reads.try_recv().unwrap();
    assert_eq!(lookup["order_id"], "EXT-UUID");
    assert!(!lookup.contains_key("after"));
    assert!(reads.try_recv().is_err());
    node.stop().await.unwrap();
    node.dispose();
    server.abort();
}

#[rstest]
#[case::claimed_equity(Delivery::Snapshot, true, false)]
#[case::unclaimed_option(Delivery::Snapshot, false, true)]
#[case::claimed_option(Delivery::IncompleteSnapshot, true, true)]
#[case::live_equity(Delivery::Live, true, false)]
#[case::live_option_late_stream(Delivery::Stream, true, true)]
#[case::filtered(Delivery::Filtered, false, false)]
#[tokio::test]
async fn first_external_close(
    #[case] delivery: Delivery,
    #[case] claimed: bool,
    #[case] option: bool,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (symbol, class, event, terminal) = if option {
        (
            "SPY270319C00650000",
            "us_option",
            "expired",
            OrderStatus::Expired,
        )
    } else {
        ("SPY", "us_equity", "canceled", OrderStatus::Canceled)
    };
    let now = get_atomic_clock_realtime().get_time_ns();
    let closed = close_row(symbol, class, event, now);
    let (app, mut reads) = broker_api(closed.clone());
    let builder = node_builder(&http, &ws);

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut node = builder
        .with_exec_engine_config(LiveExecutionEngineConfig {
            reconciliation: false,
            filter_unclaimed_external_orders: delivery == Delivery::Filtered,
            ..Default::default()
        })
        .build()
        .unwrap();
    let instrument = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    let definition = if option {
        let mut contract = option_contract_appl();
        contract.id = instrument;
        contract.raw_symbol = instrument.symbol;
        InstrumentAny::OptionContract(contract)
    } else {
        let mut equity = equity_aapl();
        equity.id = instrument;
        equity.raw_symbol = instrument.symbol;
        InstrumentAny::Equity(equity)
    };
    let cache = node.kernel().cache();
    cache.borrow_mut().add_instrument(definition).unwrap();
    let strategy = StrategyId::from("CLAIM-001");
    let events = Rc::new(RefCell::new(Vec::new()));
    node.add_strategy(CloseObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy),
            oms_type: Some(OmsType::Netting),
            ..Default::default()
        }),
        claim: claimed.then_some(instrument),
        events: Rc::clone(&events),
    })
    .unwrap();
    let handle = node.handle();
    let engine = node.kernel().exec_engine().clone();
    let id = ClientOrderId::from("MANUAL");
    let [first, second] = activities(symbol, now);
    let timeout = Duration::from_secs(5);
    let broker = async {
        let mut socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, timeout).await;
        let snapshot_reply = if matches!(delivery, Delivery::Live | Delivery::Stream) {
            None
        } else {
            drop(socket);
            socket = accept_private(&ws).await;
            let (target, reply) = reads.recv().await.unwrap();
            assert_eq!(target, None);
            Some(reply)
        };
        socket.send(close_frame(&closed)).await.unwrap();
        if delivery == Delivery::Filtered {
            wait_until_async(
                || async { engine.borrow().filtered_unclaimed_external_order_count() > 0 },
                timeout,
            )
            .await;
        } else {
            wait_until_async(
                || async {
                    cache
                        .borrow()
                        .order_ref(&id)
                        .is_some_and(|o| o.status() == OrderStatus::Accepted)
                },
                timeout,
            )
            .await;
        }
        if let Some(reply) = snapshot_reply {
            let rows = match delivery {
                Delivery::Snapshot => vec![second.clone(), first.clone(), first.clone()],
                Delivery::IncompleteSnapshot | Delivery::Filtered => vec![first.clone()],
                Delivery::Live | Delivery::Stream => unreachable!("Live stream has no snapshot"),
            };
            reply.send(rows).unwrap();
        }
        if matches!(
            delivery,
            Delivery::IncompleteSnapshot | Delivery::Live | Delivery::Stream
        ) {
            let (target, reply) = reads.recv().await.unwrap();
            assert_eq!(target.as_deref(), Some("EXT-UUID"));
            if delivery == Delivery::IncompleteSnapshot {
                wait_until_async(
                    || async {
                        cache
                            .borrow()
                            .order_ref(&id)
                            .is_some_and(|o| o.status() == OrderStatus::PartiallyFilled)
                    },
                    timeout,
                )
                .await;
                assert!(!engine.borrow().check_connected());
            }
            if delivery == Delivery::Stream {
                socket.send(close_frame(&closed)).await.unwrap();
                let mut conflicting = closed.clone();
                conflicting["status"] = json!("canceled");
                socket.send(close_frame(&conflicting)).await.unwrap();
                for trade in [&first, &first, &second, &second] {
                    socket.send(fill_frame(&closed, trade)).await.unwrap();
                }
                wait_until_async(
                    || async { cache.borrow().order_ref(&id).is_some_and(|o| o.is_closed()) },
                    timeout,
                )
                .await;
                drop(reply);
            } else {
                reply.send(vec![first, second.clone(), second]).unwrap();
            }
        }
        wait_until_async(|| async { engine.borrow().check_connected() }, timeout).await;
        if delivery != Delivery::Filtered {
            wait_until_async(
                || async {
                    cache
                        .borrow()
                        .order_ref(&id)
                        .is_some_and(|o| o.filled_qty() == Quantity::from(2))
                },
                timeout,
            )
            .await;
            let cache = cache.borrow();
            let order = cache.order_ref(&id).unwrap();
            assert_eq!(order.status(), terminal);
            assert_eq!(order.ts_last(), now);
        }
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(reads.try_recv().is_err());
    {
        let cache = cache.borrow();
        let positions = cache.positions_open(None, Some(&instrument), None, None, None);
        if delivery == Delivery::Filtered {
            assert!(cache.order_ref(&id).is_none());
            assert!(positions.is_empty());
        } else {
            let order = cache.order_ref(&id).unwrap();
            assert_eq!(
                order.strategy_id(),
                if claimed {
                    strategy
                } else {
                    StrategyId::external()
                }
            );
            assert_eq!(order.venue_order_id(), Some("EXT-UUID".into()));
            assert_eq!(order.quantity(), Quantity::from(5));
            assert_eq!(order.trade_ids().len(), 2);
            let prices: Vec<_> = order
                .events_ref()
                .iter()
                .filter_map(|e| match e {
                    OrderEventAny::Filled(fill) => Some(fill.last_px),
                    _ => None,
                })
                .collect();
            assert_eq!(prices, [Price::from("11.00"), Price::from("12.00")]);
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].quantity, Quantity::from(2));
            assert_eq!(positions[0].trade_ids.len(), 2);
        }
    }
    if claimed {
        assert_eq!(
            *events.borrow(),
            [
                OrderEventType::Accepted,
                OrderEventType::Filled,
                OrderEventType::Filled,
                if option {
                    OrderEventType::Expired
                } else {
                    OrderEventType::Canceled
                }
            ]
        );
    } else {
        assert!(events.borrow().is_empty());
    }
    node.dispose();
    server.abort();
}

#[rstest]
#[case::stream(Delivery::Stream, false)]
#[case::mixed(Delivery::IncompleteSnapshot, false)]
#[case::registration_during_snapshot(Delivery::IncompleteSnapshot, true)]
#[case::reconnect(Delivery::Snapshot, false)]
#[tokio::test]
async fn external_close_before_registration(
    #[case] delivery: Delivery,
    #[case] register_early: bool,
) {
    tokio::time::timeout(
        Duration::from_secs(10),
        deliver_before_registration(delivery, register_early),
    )
    .await
    .expect("Expected the external close without engine registration");
}

async fn deliver_before_registration(delivery: Delivery, register_early: bool) {
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let now = get_atomic_clock_realtime().get_time_ns();
    let closed = close_row("SPY", "us_equity", "canceled", now);
    let [first, second] = activities("SPY", now);
    let mut stale = closed.clone();
    stale["status"] = json!("partially_filled");
    stale["updated_at"] = second["transaction_time"].clone();
    let (app, mut reads) = broker_api(stale);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, original, mut events, server) =
        connect_with_listener(app, cache.clone(), CancellationToken::new(), &ws).await;

    // Leave the reports queued until all fills have been sent
    let (mut socket, snapshot) = if delivery == Delivery::Stream {
        (original, None)
    } else {
        drop(original);
        let socket = accept_private(&ws).await;
        let (target, reply) = reads.recv().await.unwrap();
        assert_eq!(target, None);
        (socket, Some(reply))
    };
    socket.send(close_frame(&closed)).await.unwrap();
    let Some(ExecutionEvent::Report(ExecutionReport::Order(report))) = events.recv().await else {
        panic!("Expected the original external order status");
    };
    assert_eq!(report.order_status, OrderStatus::Canceled);
    let mut conflicting = closed.clone();
    conflicting["status"] = json!("expired");
    socket.send(close_frame(&conflicting)).await.unwrap();
    stream_update(&mut socket, "AFTER-CONFLICT", false).await;
    assert!(matches!(
        events.recv().await,
        Some(ExecutionEvent::Report(ExecutionReport::Order(r)))
            if r.venue_order_id.as_str() == "AFTER-CONFLICT"
    ));
    let stream = delivery != Delivery::Snapshot;
    if stream {
        socket.send(fill_frame(&closed, &first)).await.unwrap();
        socket.send(fill_frame(&closed, &first)).await.unwrap();
        let Some(ExecutionEvent::Report(ExecutionReport::OrderWithFills(close, fills))) =
            events.recv().await
        else {
            panic!("Expected the partial execution with the original close");
        };
        assert_eq!(close.order_status, report.order_status);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].last_px, Price::from("11.00"));
    }
    if register_early {
        register_acceptance(&client, &cache, &report);
    }
    if let Some(reply) = snapshot {
        reply.send(vec![second, first.clone(), first]).unwrap();
    } else {
        socket.send(fill_frame(&closed, &second)).await.unwrap();
    }
    let Some(ExecutionEvent::Report(ExecutionReport::OrderWithFills(close, fills))) =
        events.recv().await
    else {
        panic!("Expected fills paired with the first closing status");
    };
    assert_eq!(close.order_status, report.order_status);
    assert_eq!(close.ts_last, report.ts_last);
    assert_eq!(close.quantity, Quantity::from(5));
    assert_eq!(fills.len(), if stream { 1 } else { 2 });
    assert_eq!(
        fills
            .iter()
            .map(|f| f.last_qty.as_decimal())
            .sum::<Decimal>(),
        if stream { Decimal::ONE } else { Decimal::TWO }
    );
    assert_eq!(fills.last().unwrap().last_px, Price::from("12.00"));
    wait_until_async(|| async { client.is_connected() }, Duration::from_secs(3)).await;
    assert!(
        fills
            .iter()
            .all(|f| f.client_order_id == report.client_order_id)
    );

    if !register_early {
        register_acceptance(&client, &cache, &report);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(300), reads.recv())
            .await
            .is_err(),
        "Complete executions must not trigger another order-specific fill read"
    );
    client.disconnect().await.unwrap();
    server.abort();
}

// The engine registers the acceptance before draining the queued fill reports
fn register_acceptance(
    client: &AlpacaExecutionClient,
    cache: &RefCell<Cache>,
    report: &OrderStatusReport,
) {
    let id = report.client_order_id.unwrap();
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(report.instrument_id)
        .client_order_id(id)
        .side(OrderSide::Buy)
        .price(report.price.unwrap())
        .quantity(report.quantity)
        .build();
    let strategy = order.strategy_id();
    let accepted = accept_order(order, report.account_id, report.venue_order_id.as_str());
    cache
        .borrow_mut()
        .add_order(accepted, None, Some("ALPACA".into()), false)
        .unwrap();
    client.register_external_order(
        id,
        report.venue_order_id,
        report.instrument_id,
        strategy,
        report.ts_init,
    );
}
