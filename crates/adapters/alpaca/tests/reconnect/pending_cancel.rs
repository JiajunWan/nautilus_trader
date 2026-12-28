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

//! Late executions already represented by a startup position correction.

use std::sync::OnceLock;

use nautilus_common::testing::wait_until_async;
use nautilus_model::events::{
    OrderUpdated,
    order::spec::{OrderPendingCancelSpec, OrderPendingUpdateSpec},
};
use tokio_util::sync::CancellationToken;

use super::{super::connect, *};

type FillReads = mpsc::UnboundedReceiver<(Option<String>, oneshot::Sender<Vec<Value>>)>;

fn account_api(
    symbol: &'static str,
    class: &'static str,
    qty: &'static str,
) -> (Router, FillReads) {
    let (requests, reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/positions",
            get(move || async move {
                Json(json!([{
                    "symbol":symbol,"asset_class":class,"qty":qty,
                    "side":"long","avg_entry_price":"100.00"
                }]))
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let (send, receive) = oneshot::channel();
                requests.send((q.get("order_id").cloned(), send)).unwrap();
                async move { Json(receive.await.unwrap()) }
            }),
        );
    (app, reads)
}

async fn answer(reads: &mut FillReads, target: Option<&str>, rows: Vec<Value>) {
    let (requested, response) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .expect("Expected a fill history query")
        .unwrap();
    assert_eq!(requested.as_deref(), target);
    response.send(rows).unwrap();
}

fn activity(symbol: &str, id: &str, ts: UnixNanos) -> Value {
    json!({
        "id":format!("trade-{id}"), "order_id":id, "symbol":symbol, "side":"buy",
        "qty":"1", "cum_qty":"1", "price":"100.00", "transaction_time":ts.to_rfc3339()
    })
}

fn replacement_order(trader: TraderId, strategy: StrategyId, account: AccountId) -> OrderAny {
    let id = ClientOrderId::from("ORIGINAL");
    let order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .strategy_id(strategy)
        .instrument_id("AAPL.ALPACA".into())
        .client_order_id(id)
        .side(OrderSide::Buy)
        .price(Price::from("100"))
        .quantity(Quantity::from(1))
        .build();
    accept_order(order, account, "A")
}

fn replacement_history(executed: UnixNanos, multihop: bool) -> (Router, FillReads, Value) {
    let row = |id: &str, previous: Option<&str>, next: Option<&str>, status, qty, filled| {
        json!({
            "id":id,"client_order_id":if id == "A" {"ORIGINAL"} else {id},
            "replaces":previous,"replaced_by":next,"symbol":"AAPL","asset_class":"us_equity",
            "type":"limit","side":"buy","time_in_force":"day","limit_price":"100",
            "status":status,"qty":qty,"filled_qty":filled,
            "created_at":(executed - DurationNanos::from_secs(10)).to_rfc3339(),
            "updated_at":executed.to_rfc3339(),
        })
    };
    let mut rows = vec![row("A", None, Some("B"), "replaced", "1", "0")];
    let qty = if multihop { "1" } else { "2" };
    let mut trade = row(
        "B",
        Some("A"),
        None,
        if multihop {
            "partially_filled"
        } else {
            "filled"
        },
        "2",
        qty,
    );
    trade["filled_avg_price"] = json!("100");
    if multihop {
        rows.push(row("B", Some("A"), Some("C"), "replaced", "2", "1"));
        rows.push(row("C", Some("B"), None, "canceled", "3", "1"));
    } else {
        trade["filled_at"] = json!(executed.to_rfc3339());
        rows.push(trade.clone());
    }
    let (app, reads) = account_api("AAPL", "us_equity", qty);
    let app = app.route(
        "/v2/orders",
        get(move |Query(q): Query<HashMap<String, String>>| {
            // The completed replacement is invisible to connect's working order lookup
            let history = if q["status"] == "open" {
                vec![]
            } else {
                rows.clone()
            };
            async move { Json(history) }
        }),
    );
    (app, reads, trade)
}

#[derive(Debug)]
struct ReplacementObserver {
    core: StrategyCore,
    observations: mpsc::UnboundedSender<OrderAny>,
}

impl DataActor for ReplacementObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let order = self.cache().order(&"ORIGINAL".into()).unwrap();
        self.observations.send(order).unwrap();
        Ok(())
    }
}

nautilus_strategy!(ReplacementObserver, {
    fn on_order_updated(&mut self, event: OrderUpdated) {
        let order = self.cache().order(&event.client_order_id).unwrap();
        self.observations.send(order).unwrap();
    }
});

#[rstest]
#[tokio::test]
async fn startup_applies_replacement_before_fills(
    #[values(false, true)] late: bool,
    #[values(false, true)] cancel: bool,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let account = config.account_id;
    let executed = get_atomic_clock_realtime().get_time_ns() - DurationNanos::from_secs(10);
    let (app, mut reads, successor) = replacement_history(executed, false);
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let strategy = StrategyId::from("RECOVERY-001");
    let client = ClientId::from("ALPACA");
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .with_reconciliation_lookback_mins(5)
    .add_exec_client(
        Some(client.to_string()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config),
    )
    .unwrap()
    .build()
    .unwrap();
    let cache = node.kernel().cache();
    let mut equity = equity_aapl();
    equity.id = "AAPL.ALPACA".into();
    let instrument = equity.id;
    cache.borrow_mut().add_instrument(equity.into()).unwrap();
    let trader = node.kernel().trader_id();
    let id = ClientOrderId::from("ORIGINAL");
    let mut order = replacement_order(trader, strategy, account);
    let update = OrderPendingUpdateSpec::builder()
        .trader_id(trader)
        .strategy_id(strategy)
        .instrument_id(instrument)
        .client_order_id(id)
        .account_id(account)
        .venue_order_id("A".into())
        .build();
    order.apply(OrderEventAny::PendingUpdate(update)).unwrap();
    if cancel {
        let pending = OrderPendingCancelSpec::builder()
            .trader_id(trader)
            .strategy_id(strategy)
            .instrument_id(instrument)
            .client_order_id(id)
            .account_id(account)
            .venue_order_id("A".into())
            .build();
        order.apply(OrderEventAny::PendingCancel(pending)).unwrap();
    }
    cache
        .borrow_mut()
        .add_order(order, None, Some(client), false)
        .unwrap();
    let (observations, mut observed) = mpsc::unbounded_channel();
    node.add_strategy(ReplacementObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy),
            oms_type: Some(OmsType::Netting),
            ..Default::default()
        }),
        observations,
    })
    .unwrap();
    let handle = node.handle();
    let broker = async {
        let mut socket = accept_private(&ws).await;
        if late {
            answer(&mut reads, None, vec![]).await;
            answer(&mut reads, Some("B"), vec![]).await;
        } else {
            let mut fill = activity("AAPL", "B", executed);
            fill["qty"] = json!("2");
            fill["cum_qty"] = json!("2");
            answer(&mut reads, None, vec![fill]).await;
        }
        let start = observed.recv().await.unwrap();
        assert_eq!(start.venue_order_id(), Some("B".into()));
        assert_eq!(start.quantity(), Quantity::from(2));
        if late {
            assert!(start.filled_qty().is_zero());
            assert_eq!(start.is_pending_cancel(), cancel);
            assert!(!start.is_pending_update());
        } else {
            assert_eq!(start.status(), OrderStatus::Filled);
        }
        let trade = Message::text(
            json!({"stream":"trade_updates","data":{
                "event":"fill","order":successor,"timestamp":executed.to_rfc3339(),
                "qty":"2","price":"100"
            }})
            .to_string(),
        );
        socket.send(trade.clone()).await.unwrap();
        socket.send(trade).await.unwrap();
        wait_until_async(
            || async { handle.is_running() && cache.borrow().order(&id).unwrap().is_closed() },
            Duration::from_secs(5),
        )
        .await;
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(observed.try_recv().is_err());
    {
        let cache = cache.borrow();
        let order = cache.order_ref(&id).unwrap();
        assert_eq!(order.status(), OrderStatus::Filled);
        assert_eq!(order.filled_qty(), Quantity::from(2));
        assert_eq!(order.trade_ids().len(), 1);
        let events: Vec<_> = order
            .events_ref()
            .iter()
            .filter(|event| matches!(event, OrderEventAny::Updated(_) | OrderEventAny::Filled(_)))
            .collect();
        assert!(
            matches!(events.as_slice(),
                [OrderEventAny::Updated(update), OrderEventAny::Filled(fill)]
                if update.reconciliation && update.venue_order_id == Some("B".into())
                    && fill.venue_order_id.as_str() == "B"
            ),
            "{events:?}"
        );
        let net: Decimal = cache
            .positions_open(None, Some(&instrument), None, Some(&account), None)
            .iter()
            .map(|p| p.signed_decimal_qty())
            .sum();
        assert_eq!(net, Decimal::TWO);
    }
    node.dispose();
    server.abort();
}

#[rstest]
#[case::stream_first(true, false)]
#[case::rest_first(false, false)]
#[case::wrong_origin(false, true)]
#[tokio::test]
async fn interrupted_startup_keeps_confirmed_replacements(
    #[case] stream_first: bool,
    #[case] wrong_origin: bool,
) {
    let executed = get_atomic_clock_realtime().get_time_ns() - DurationNanos::from_secs(30);
    let (app, mut reads, trade) = replacement_history(executed, true);
    let mut equity = equity_aapl();
    equity.id = "AAPL.ALPACA".into();
    let harness = ExecutionHarness::new(
        "TEST-001".into(),
        "ALPACA".into(),
        "ALPACA-001".into(),
        equity.into(),
    );
    let cache = harness.cache();
    let order = replacement_order(
        harness.trader_id(),
        "RECOVERY-001".into(),
        harness.account_id(),
    );
    let id = order.client_order_id();
    let owner = if wrong_origin {
        "OTHER".into()
    } else {
        harness.client_id()
    };
    cache
        .borrow_mut()
        .add_order(order, None, Some(owner), false)
        .unwrap();
    let (mut client, mut socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;
    client.start().unwrap();
    let scope = [harness.instrument_id()];
    let interrupt = async {
        if !stream_first {
            // The targeted read starts only after REST has bound both replacements
            answer(&mut reads, None, vec![]).await;
        }
        let (target, resume) = reads.recv().await.unwrap();
        assert_eq!(target.as_deref(), (!stream_first).then_some("B"));
        let message = json!({"stream":"trade_updates","data":{
            "event":"partial_fill","order":trade,"timestamp":executed.to_rfc3339(),
            "qty":"1","price":"100"
        }});
        socket
            .send(Message::text(message.to_string()))
            .await
            .unwrap();
        assert!(matches!(events.recv().await.unwrap(),
            ExecutionEvent::Report(ExecutionReport::Fill(fill)) if fill.venue_order_id.as_str() == "B"
        ));
        resume.send(vec![]).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = client.generate_startup_mass_status(Some(5), &scope) => panic!("{result:?}"),
            () = interrupt => {}
        }
    })
    .await
    .unwrap();
    assert_eq!(cache.borrow().venue_order_id(&id), Some(&"A".into()));

    // An unrelated scope cannot consume the pending updates
    let unrelated = [InstrumentId::from("MSFT.ALPACA")];
    let (result, ()) = tokio::join!(
        client.generate_startup_mass_status(Some(5), &unrelated),
        async {
            answer(&mut reads, None, vec![]).await;
        }
    );
    assert!(result.unwrap().unwrap().order_reports().is_empty());
    assert_eq!(cache.borrow().venue_order_id(&id), Some(&"A".into()));

    let (result, ()) = tokio::join!(
        client.generate_startup_mass_status(Some(5), &scope),
        async {
            answer(&mut reads, None, vec![activity("AAPL", "B", executed)]).await;
        }
    );
    if wrong_origin {
        assert!(result.unwrap_err().to_string().contains("ORIGINAL"));
        assert_eq!(cache.borrow().venue_order_id(&id), Some(&"A".into()));
        assert!(events.try_recv().is_err());
        client.disconnect().await.unwrap();
        server.abort();
        return;
    }
    let mass = result.unwrap().unwrap();
    assert_eq!(
        mass.fill_reports()[&VenueOrderId::from("B")][0].client_order_id,
        Some(id)
    );
    assert!(events.try_recv().is_err());
    let order = cache.borrow().order_owned(&id).unwrap();
    let updates: Vec<_> = order
        .events_ref()
        .iter()
        .filter_map(|event| match event {
            OrderEventAny::Updated(update) if update.reconciliation => update.venue_order_id,
            _ => None,
        })
        .collect();
    assert_eq!(updates, [VenueOrderId::from("B"), VenueOrderId::from("C")]);
    assert_eq!(order.quantity(), Quantity::from(3));
    assert_eq!(order.venue_order_id(), Some("C".into()));
    assert_eq!(
        mass.order_reports().keys().copied().collect::<Vec<_>>(),
        [VenueOrderId::from("B"), VenueOrderId::from("C")]
    );
    client.disconnect().await.unwrap();
    harness.register_client(Box::new(client)).unwrap();
    let mut manager = ExecutionManager::new(
        harness.clock().clone(),
        cache.clone(),
        ExecutionManagerConfig::default(),
    )
    .unwrap();
    let result = manager
        .try_reconcile_execution_mass_status(&mass, harness.exec_engine())
        .unwrap();
    assert!(matches!(result.events.as_slice(),
        [OrderEventAny::Filled(fill), OrderEventAny::Canceled(close)]
            if fill.venue_order_id.as_str() == "B" && close.venue_order_id == Some("C".into())
    ));
    let replay = manager
        .try_reconcile_execution_mass_status(&mass, harness.exec_engine())
        .unwrap();
    assert!(replay.events.is_empty());
    let order = cache.borrow().order_owned(&id).unwrap();
    assert_eq!(order.status(), OrderStatus::Canceled);
    assert_eq!(order.filled_qty(), Quantity::from(1));
    server.abort();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Stream,
    DuringRead,
    StreamFirst,
    RestFirst,
}

#[rstest]
#[case::late_stream(Delivery::Stream)]
#[case::updated_during_startup(Delivery::DuringRead)]
#[case::reconnect_stream_first(Delivery::StreamFirst)]
#[case::reconnect_rest_first(Delivery::RestFirst)]
#[tokio::test]
async fn pending_cancel_fill_updates_only_the_order(
    #[case] delivery: Delivery,
    #[values(true, false)] cached: bool,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let account = config.account_id;
    let now = || get_atomic_clock_realtime().get_time_ns();
    let start = now();
    let submitted = start - DurationNanos::from_secs(90);
    let first = start - DurationNanos::from_secs(60);
    let executed = Arc::new(OnceLock::new());
    if delivery != Delivery::DuringRead {
        executed.set(start - DurationNanos::from_secs(30)).unwrap();
    }
    let pending = move |ts: UnixNanos| {
        json!({
            "id":"X", "client_order_id":"X", "symbol":"AAPL", "asset_class":"us_equity",
            "type":"market", "side":"buy", "time_in_force":"day", "qty":"2",
            "status":"pending_cancel", "filled_qty":"1", "filled_avg_price":"100.00",
            "created_at":submitted.to_rfc3339(), "updated_at":ts.to_rfc3339()
        })
    };

    // The earlier trade puts the synthetic opening before X's execution. The timestamp
    // of that opening alone cannot tell the engine that the position already holds X.
    let mut earlier = pending(first);
    earlier["id"] = json!("Y");
    earlier["client_order_id"] = json!("Y");
    earlier["qty"] = json!("1");
    earlier["status"] = json!("filled");
    let observed = executed.clone();
    let (app, mut reads) = account_api("AAPL", "us_equity", "2");
    let app = app
        .route(
            "/v2/assets/AAPL",
            get(|| async {
                Json(json!({
                    "symbol":"AAPL","class":"us_equity","exchange":"NASDAQ",
                    "status":"active","tradable":true,"fractionable":true
                }))
            }),
        )
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let rows = if q["status"] == "all" {
                    vec![earlier.clone(), pending(*observed.get_or_init(now))]
                } else {
                    observed.get().copied().map(pending).into_iter().collect()
                };
                async move { Json(rows) }
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .with_reconciliation_lookback_mins(5)
    .add_exec_client(
        Some("ALPACA".into()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config),
    )
    .unwrap()
    .build()
    .unwrap();
    let id = ClientOrderId::from("X");
    let instrument = InstrumentId::from("AAPL.ALPACA");
    let cache = node.kernel().cache();
    if cached {
        let order = accepted_order(
            node.kernel().trader_id(),
            StrategyId::from("LOCAL-001"),
            account,
            instrument,
            "X",
            OrderSide::Buy,
        );
        cache
            .borrow_mut()
            .add_order(order, None, Some(ClientId::from("ALPACA")), false)
            .unwrap();
    }
    let handle = node.handle();
    let reconnect = matches!(delivery, Delivery::StreamFirst | Delivery::RestFirst);
    let net = || {
        cache
            .borrow()
            .positions_open(None, Some(&instrument), None, Some(&account), None)
            .iter()
            .map(|p| p.signed_decimal_qty())
            .sum::<Decimal>()
    };
    let broker = async {
        let mut socket = accept_private(&ws).await;
        answer(&mut reads, None, vec![activity("AAPL", "Y", first)]).await;
        answer(&mut reads, Some("X"), vec![]).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let ts = *executed.get().unwrap();
        assert_eq!(net(), Decimal::TWO);
        assert_eq!(
            cache.borrow().order(&id).unwrap().filled_qty(),
            Quantity::from(0)
        );

        let mut row = pending(ts);
        let update = |event: &str, row: &Value| {
            Message::text(
                json!({
                    "stream":"trade_updates", "data":{
                        "event":event, "timestamp":row["updated_at"], "order":row,
                        "qty":"1", "price":"100.00"
                    }
                })
                .to_string(),
            )
        };
        row["status"] = json!("partially_filled");
        let late = update("partial_fill", &row);
        if reconnect {
            drop(socket);
            socket = accept_private(&ws).await;
        }
        if delivery == Delivery::RestFirst {
            answer(&mut reads, None, vec![]).await;
            answer(&mut reads, Some("X"), vec![activity("AAPL", "X", ts)]).await;
        } else {
            socket.send(late.clone()).await.unwrap();
        }
        wait_until_async(
            || async { cache.borrow().order(&id).unwrap().filled_qty() == Quantity::from(1) },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(net(), Decimal::TWO);
        if delivery == Delivery::StreamFirst {
            answer(&mut reads, None, vec![]).await;
        }
        socket.send(late).await.unwrap();

        row["updated_at"] = json!(now().to_rfc3339());
        let end = if reconnect {
            row["status"] = json!("filled");
            row["filled_qty"] = json!("2");
            socket.send(update("fill", &row)).await.unwrap();
            OrderStatus::Filled
        } else {
            row["status"] = json!("canceled");
            socket.send(update("canceled", &row)).await.unwrap();
            OrderStatus::Canceled
        };
        wait_until_async(
            || async { cache.borrow().order(&id).unwrap().status() == end },
            Duration::from_secs(5),
        )
        .await;
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(reads.try_recv().is_err());
    assert_eq!(net(), Decimal::from(2 + u32::from(reconnect)));
    let cache = cache.borrow();
    let order = cache.order_ref(&id).unwrap();
    let fills: Vec<_> = order
        .events_ref()
        .iter()
        .filter_map(|event| match event {
            OrderEventAny::Filled(fill) => Some(fill),
            _ => None,
        })
        .collect();
    assert_eq!(fills.len(), 1 + usize::from(reconnect));
    assert_eq!(order.filled_qty(), Quantity::from(1 + u32::from(reconnect)));
    assert_eq!(fills[0].venue_order_id, VenueOrderId::from("X"));
    assert_eq!(fills[0].ts_event, *executed.get().unwrap());
    assert!(fills[0].reconciliation);
    assert!(fills[0].position_id.is_none());
    if reconnect {
        assert!(!fills[1].reconciliation);
        assert!(fills[1].position_id.is_some());
    }
    server.abort();
}

fn replacement_api(
    symbol: &'static str,
    class: &'static str,
    source: &'static str,
    executed: UnixNanos,
) -> (Router, FillReads) {
    let trade_offset = match source {
        "A" => 0,
        "B" => 10,
        "C" => 20,
        _ => unreachable!(),
    };
    let submitted = executed - DurationNanos::from_secs(trade_offset + 5);
    let row = move |id: &str, previous: Option<&str>, next: Option<&str>, filled: bool, offset| {
        let created = submitted + DurationNanos::from_secs(offset);
        json!({
            "id":id, "client_order_id":format!("local-{id}"), "symbol":symbol, "asset_class":class,
            "type":"limit", "side":"buy", "time_in_force":"day", "qty":"3", "limit_price":"100",
            "status":if next.is_some() {"replaced"} else {"pending_cancel"},
            "replaces":previous, "replaced_by":next, "filled_qty":if filled {"1"} else {"0"},
            "created_at":created.to_rfc3339(),
            "updated_at":(created + DurationNanos::from_secs(9)).to_rfc3339()
        })
    };
    let (app, reads) = account_api(symbol, class, "1");
    let app = app.route(
        "/v2/orders",
        get(move |Query(q): Query<HashMap<String, String>>| async move {
            Json(if q["status"] == "open" {
                vec![
                    row("C", Some("B"), None, true, 20),
                    super::super::order("FLAT", false),
                ]
            } else {
                vec![
                    row("B", Some("A"), Some("C"), source != "C", 10),
                    row("A", None, Some("B"), source == "A", 0),
                ]
            })
        }),
    );
    (app, reads)
}

#[rstest]
#[case::completion("partially_filled", "2", false, OrderStatus::Filled)]
#[case::pending("pending_cancel", "3", false, OrderStatus::PartiallyFilled)]
#[case::already_filled("filled", "2", false, OrderStatus::Filled)]
#[case::canceled("canceled", "3", false, OrderStatus::Canceled)]
#[case::expired("expired", "3", false, OrderStatus::Expired)]
#[case::stream_fill("partially_filled", "2", true, OrderStatus::Filled)]
#[tokio::test]
async fn startup_keeps_external_replacement_history(
    #[case] status: &'static str,
    #[case] quantity: &'static str,
    #[case] stream: bool,
    #[case] expected: OrderStatus,
    #[values((30, 20), (360, 20), (360, 330))] ages_secs: (u64, u64),
) {
    let mut equity = equity_aapl();
    equity.id = "AAPL.ALPACA".into();
    let harness = ExecutionHarness::new(
        TraderId::from("TEST-001"),
        ClientId::from("ALPACA"),
        AccountId::from("ALPACA-001"),
        equity.into(),
    );
    let cache = harness.cache();
    let now = get_atomic_clock_realtime().get_time_ns();
    let time = move |seconds| now - DurationNanos::from_secs(seconds);
    let start = time(300);
    let (first_fill, replaced) = (time(ages_secs.0), time(ages_secs.1));
    let (app, mut reads) = account_api("AAPL", "us_equity", "2");
    let closed = |status: &str| matches!(status, "filled" | "canceled" | "expired");
    let row = move |id: &str, status: &str| {
        let current = id == "B";
        let created = if current {
            replaced
        } else {
            first_fill - DurationNanos::from_secs(10)
        };
        json!({
            "id":id, "client_order_id":id, "symbol":"AAPL", "asset_class":"us_equity",
            "type":"limit", "side":"buy", "time_in_force":"day", "qty":quantity, "limit_price":"100",
            "status":status, "filled_qty":if current && closed(status) {"2"} else {"1"},
            "filled_at":(status == "filled").then(|| time(10).to_rfc3339()),
            "replaces":current.then_some("A"), "replaced_by":(!current).then_some("B"),
            "created_at":created.to_rfc3339(),
            "updated_at":(current && closed(status)).then(|| time(5).to_rfc3339()),
        })
    };
    let app = app
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                Json(match q["status"].as_str() {
                    "open" if closed(status) => vec![],
                    "all" if replaced < start => vec![],
                    "all" if first_fill >= start => vec![row("A", "replaced"), row("B", status)],
                    _ => vec![row("B", status)],
                })
            }),
        )
        .route(
            "/v2/orders/A",
            get(move || async move { Json(row("A", "replaced")) }),
        )
        .route(
            "/v2/orders/B",
            get(move || async move { Json(row("B", status)) }),
        );
    let (client, mut socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;
    let first = activity("AAPL", "A", first_fill);
    let mut second = activity("AAPL", "B", time(10));
    second["cum_qty"] = json!("2");
    let (mass, queued) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(client.generate_startup_mass_status(Some(5), &[]), async {
            let queued = if stream {
                let update = json!({"stream":"trade_updates","data":{
                    "event":"fill","order":row("B", "filled"),"timestamp":time(10).to_rfc3339(),
                    "qty":"1","price":"100"
                }});
                socket
                    .send(Message::text(update.to_string()))
                    .await
                    .unwrap();
                Some(events.recv().await.unwrap())
            } else {
                None
            };

            if first_fill < start {
                answer(&mut reads, None, vec![second]).await;
                answer(&mut reads, Some("A"), vec![first]).await;
            } else {
                answer(&mut reads, None, vec![first, second]).await;
            }
            queued
        })
    })
    .await
    .unwrap();
    let mass = mass.unwrap().unwrap();
    assert!(mass.reports_complete());
    assert!(reads.try_recv().is_err());
    assert_eq!(mass.order_reports().len(), 2);
    let report = &mass.order_reports()[&VenueOrderId::from("B")];
    assert_eq!(report.filled_qty, Quantity::from(2));
    assert_eq!(
        report.order_status,
        if status == "pending_cancel" {
            OrderStatus::PendingCancel
        } else {
            expected
        }
    );
    harness.register_client(Box::new(client)).unwrap();
    let mut manager = ExecutionManager::new(
        harness.clock().clone(),
        cache.clone(),
        ExecutionManagerConfig::default(),
    )
    .unwrap();
    let strategy = if stream || closed(status) {
        let strategy = StrategyId::from("TEST-001");
        manager
            .claim_external_orders(harness.instrument_id(), strategy)
            .unwrap();
        strategy
    } else {
        StrategyId::external()
    };
    let result = manager
        .try_reconcile_execution_mass_status(&mass, harness.exec_engine())
        .unwrap();
    assert!(result.unresolved_positions.is_empty());

    if let Some(event) = queued {
        AsyncRunner::handle_exec_event(event);
    }
    let cache = cache.borrow();
    assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
    let order = cache.order_ref(&"B".into()).unwrap();
    assert_eq!(order.strategy_id(), strategy);
    assert_eq!(order.status(), expected);
    assert_eq!(
        order.venue_order_ids(),
        [&VenueOrderId::from("A"), &VenueOrderId::from("B")]
    );
    assert_eq!(order.trade_ids().len(), 2);
    assert_eq!(order.filled_qty(), Quantity::from(2));
    let positions = cache.positions_open(None, None, None, None, None);
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity, order.filled_qty());
    assert!(
        order
            .trade_ids()
            .iter()
            .all(|id| positions[0].trade_ids.contains(id))
    );
    server.abort();
}

#[rstest]
#[case::oldest("A", true)]
#[case::middle("B", true)]
#[case::current("C", false)]
#[tokio::test]
async fn pending_cancel_requires_only_predecessor_executions(
    #[case] source: &'static str,
    #[case] must_retry: bool,
    #[values(("AAPL", "us_equity"), ("AAPL301220C00200000", "us_option"))] asset: (
        &'static str,
        &'static str,
    ),
) {
    let (symbol, class) = asset;
    let executed = get_atomic_clock_realtime().get_time_ns() - DurationNanos::from_secs(30);
    let (app, mut reads) = replacement_api(symbol, class, source, executed);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, _socket, _events, server) =
        connect(app, cache, CancellationToken::new()).await;
    let mut snapshot = async |fills| {
        let (result, ()) = tokio::join!(client.generate_mass_status(Some(5)), async {
            answer(&mut reads, None, vec![]).await;
            answer(&mut reads, Some(source), fills).await;
        });
        result
    };
    let result = snapshot(vec![]).await;
    if must_retry {
        let message = format!("{:#}", result.unwrap_err());
        assert!(message.contains("local-C"), "{message}");
        assert!(message.contains("current C"), "{message}");
        assert!(
            message.contains(&format!("predecessor {source}")),
            "{message}"
        );
        assert!(message.contains("missing 1"), "{message}");
    } else {
        let mass = result.unwrap().unwrap();
        assert!(!mass.reports_complete());
        assert_eq!(
            mass.order_reports()[&VenueOrderId::from("C")].order_status,
            OrderStatus::PendingCancel
        );
    }
    let mass = snapshot(vec![activity(symbol, source, executed)])
        .await
        .unwrap()
        .unwrap();
    assert!(mass.reports_complete());
    let positions = mass.position_reports();
    let flat = &positions[&InstrumentId::from("SPY.ALPACA")][0];
    let open = &positions[&InstrumentId::from(format!("{symbol}.ALPACA").as_str())][0];
    assert!(flat.quantity.is_zero());
    assert_eq!(open.quantity, Quantity::from(1));
    assert!(open.ts_last > mass.ts_init);
    assert_eq!(open.ts_init, open.ts_last);
    assert_eq!(flat.ts_init, open.ts_last);
    assert_eq!(flat.ts_last, open.ts_last);
    let reports = mass.fill_reports();
    assert_eq!(reports.len(), 1);
    let fills = &reports[&VenueOrderId::from(source)];
    assert_eq!(fills.len(), 1);
    assert_eq!(
        fills[0].client_order_id,
        Some(ClientOrderId::from("local-C"))
    );
    assert!(reads.try_recv().is_err());
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::stream_only(false)]
#[case::also_in_rest(true)]
#[tokio::test]
async fn startup_merges_a_late_predecessor_fill(#[case] in_rest: bool) {
    let executed = get_atomic_clock_realtime().get_time_ns() - DurationNanos::from_secs(30);
    let (app, mut reads) = replacement_api("AAPL", "us_equity", "A", executed);
    let stream = json!({"stream":"trade_updates","data":{
        "event":"partial_fill","timestamp":executed.to_rfc3339(),"qty":"1","price":"100",
        "order":{
            "id":"A","client_order_id":"local-A","symbol":"AAPL","asset_class":"us_equity",
            "type":"limit","side":"buy","time_in_force":"day","qty":"3","limit_price":"100",
            "created_at":(executed - DurationNanos::from_secs(5)).to_rfc3339(),
            "updated_at":executed.to_rfc3339(), "filled_qty":"1","status":"partially_filled"
        }
    }});
    let mut equity = equity_aapl();
    equity.id = "AAPL.ALPACA".into();
    let local = ClientOrderId::from("local-A");
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(equity.id)
        .client_order_id(local)
        .side(OrderSide::Buy)
        .price(Price::from("100"))
        .quantity(Quantity::from(3))
        .build();
    let mut cache = Cache::default();
    cache.add_instrument(equity.into()).unwrap();
    cache
        .add_order(
            accept_order(order, "ALPACA-001".into(), "A"),
            None,
            Some("ALPACA".into()),
            false,
        )
        .unwrap();
    let (mut client, mut socket, mut events, server) =
        connect(app, Rc::new(RefCell::new(cache)), CancellationToken::new()).await;
    let (mass, queued) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(client.generate_mass_status(Some(5)), async {
            answer(&mut reads, None, vec![]).await;
            let (id, reply) = reads.recv().await.unwrap();
            assert_eq!(id.as_deref(), Some("A"));
            for venue in ["B", "C"] {
                let ExecutionEvent::Order(OrderEventAny::Updated(update)) =
                    events.recv().await.unwrap()
                else {
                    panic!("Expected a replacement")
                };
                assert_eq!(update.venue_order_id, Some(venue.into()));
            }
            socket
                .send(Message::text(stream.to_string()))
                .await
                .unwrap();
            let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = events.recv().await.unwrap()
            else {
                panic!("Expected the predecessor execution")
            };
            reply
                .send(if in_rest {
                    vec![activity("AAPL", "A", executed)]
                } else {
                    vec![]
                })
                .unwrap();
            fill
        })
    })
    .await
    .unwrap();
    let mass = mass.unwrap().unwrap();
    assert!(mass.reports_complete());
    assert_eq!(mass.order_reports().len(), 2);
    let reports = mass.fill_reports();
    assert_eq!(reports.len(), 1);
    let fills = &reports[&VenueOrderId::from("A")];
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].trade_id, queued.trade_id);
    assert_eq!(fills[0].ts_event, executed);
    assert_eq!(fills[0].client_order_id, Some(local));
    assert_eq!(
        mass.order_reports()[&VenueOrderId::from("C")].order_status,
        OrderStatus::PendingCancel
    );
    assert!(reads.try_recv().is_err());
    client.disconnect().await.unwrap();
    server.abort();
}
