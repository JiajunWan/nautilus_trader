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

//! End-to-end coverage for periodic reconciliation on an active private stream.

use std::sync::atomic::AtomicUsize;

use nautilus_alpaca::factories::AlpacaExecutionClientFactory;
use nautilus_common::{
    actor::DataActor,
    messages::execution::{CancelOrder, GenerateOrderStatusReport, TradingCommand},
    msgbus::{self, MessagingSwitchboard},
    testing::wait_until_async,
};
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
    node::LiveNode,
};
use nautilus_model::{
    events::{OrderCanceled, OrderFilled},
    identifiers::{StrategyId, VenueOrderId},
    instruments::{Equity, InstrumentAny, stubs::equity_aapl},
    orders::stubs::TestOrderEventStubs,
};
use nautilus_trading::{StrategyConfig, StrategyCore, nautilus_strategy};

use super::*;

#[path = "order_queries.rs"]
mod order_queries;

#[derive(Debug)]
struct OrderObserver {
    core: StrategyCore,
    fills: mpsc::UnboundedSender<OrderFilled>,
    cancels: mpsc::UnboundedSender<OrderCanceled>,
}

nautilus_strategy!(OrderObserver, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        Some(vec![InstrumentId::from("SPY.ALPACA")])
    }

    fn on_order_filled(&mut self, fill: &OrderFilled) {
        self.fills.send(fill.clone()).unwrap();
    }

    fn on_order_canceled(&mut self, cancel: &OrderCanceled) {
        self.cancels.send(*cancel).unwrap();
    }
});

impl DataActor for OrderObserver {}

struct OrderEvents {
    fills: mpsc::UnboundedReceiver<OrderFilled>,
    cancels: mpsc::UnboundedReceiver<OrderCanceled>,
}

fn account_routes() -> Router {
    Router::new()
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number":"TEST","currency":"USD","cash":"10000"}))
            }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/assets/SPY",
            get(|| async {
                Json(json!({"symbol":"SPY","class":"us_equity",
        "exchange":"ARCA","status":"active","tradable":true,"fractionable":false}))
            }),
        )
}

fn periodic_broker(positions: Value) -> Router {
    account_routes().route("/v2/positions", get(async move || Json(positions.clone())))
}

fn open_order_checks(open_check_threshold_ms: u32) -> LiveExecutionEngineConfig {
    LiveExecutionEngineConfig {
        reconciliation_startup_delay_secs: 0.0,
        open_check_interval_secs: Some(0.1),
        open_check_threshold_ms,
        open_check_missing_retries: 1,
        single_order_query_delay_ms: 0,
        ..LiveExecutionEngineConfig::default()
    }
}

fn periodic_node(
    http: &TcpListener,
    ws: &TcpListener,
    strategy_id: StrategyId,
    checks: LiveExecutionEngineConfig,
) -> (LiveNode, AccountId, OrderEvents) {
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let account = config.account_id;
    let node_config = LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..LiveNodeConfig::default()
    };
    let mut node = LiveNodeBuilder::from_config(node_config)
        .unwrap()
        .with_exec_engine_config(checks)
        .add_exec_client(
            Some("ALPACA".into()),
            Box::new(AlpacaExecutionClientFactory),
            Box::new(config),
        )
        .unwrap()
        .build()
        .unwrap();
    let (fills, fill_rx) = mpsc::unbounded_channel();
    let (cancels, cancel_rx) = mpsc::unbounded_channel();
    node.add_strategy(OrderObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy_id),
            ..StrategyConfig::default()
        }),
        fills,
        cancels,
    })
    .unwrap();
    let events = OrderEvents {
        fills: fill_rx,
        cancels: cancel_rx,
    };
    (node, account, events)
}

fn cache_spy(cache: &RefCell<Cache>) -> InstrumentId {
    let instrument = InstrumentId::from("SPY.ALPACA");
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(Equity {
            id: instrument,
            raw_symbol: instrument.symbol,
            ..equity_aapl()
        }))
        .unwrap();
    instrument
}

fn cache_accepted_order(
    cache: &RefCell<Cache>,
    mut order: OrderAny,
    account: AccountId,
    venue: VenueOrderId,
    now: UnixNanos,
) {
    order
        .apply(TestOrderEventStubs::submitted(&order, account))
        .unwrap();
    let OrderEventAny::Accepted(mut acceptance) =
        TestOrderEventStubs::accepted(&order, account, venue)
    else {
        unreachable!("Expected cached order acceptance");
    };
    // Missing-order checks only consider orders updated inside the lookback window.
    acceptance.ts_event = now;
    acceptance.ts_init = now;
    order.apply(OrderEventAny::Accepted(acceptance)).unwrap();
    cache
        .borrow_mut()
        .add_order(order, None, Some("ALPACA".into()), false)
        .unwrap();
}

fn cancel_order(cache: &RefCell<Cache>, id: ClientOrderId, now: UnixNanos) {
    let command = {
        let cache = cache.borrow();
        let order = cache.order_ref(&id).unwrap();
        CancelOrder::new(
            order.trader_id(),
            Some("ALPACA".into()),
            order.strategy_id(),
            order.instrument_id(),
            id,
            order.venue_order_id(),
            UUID4::new(),
            now,
            None,
            None,
        )
    };
    msgbus::send_trading_command(
        MessagingSwitchboard::exec_engine_queue_execute(),
        TradingCommand::CancelOrder(command),
    );
}

async fn hold_response<T>(requests: &mpsc::UnboundedSender<(T, oneshot::Sender<()>)>, endpoint: T) {
    let (release, wait) = oneshot::channel();
    requests.send((endpoint, release)).unwrap();
    wait.await.unwrap();
}

struct OcoLeg {
    client: ClientOrderId,
    venue: VenueOrderId,
    row: Value,
}

fn cache_oco_exits(
    node: &LiveNode,
    account: AccountId,
    strategy: StrategyId,
    accepted: UnixNanos,
) -> [OcoLeg; 2] {
    let cache = node.kernel().cache();
    let instrument = cache_spy(&cache);
    let profit = ClientOrderId::from("PROFIT");
    let stop = ClientOrderId::from("STOP");
    let leg = |kind, client, sibling| {
        let mut builder = OrderTestBuilder::new(kind);
        builder
            .trader_id(node.kernel().trader_id())
            .strategy_id(strategy)
            .instrument_id(instrument)
            .client_order_id(client)
            .order_list_id("OCO".into())
            .contingency_type(ContingencyType::Oco)
            .linked_order_ids(vec![sibling])
            .side(OrderSide::Sell)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(1));
        builder
    };
    let mut profit_row = bracket_row("PROFIT-UUID", "PROFIT", "limit", "sell", false);
    profit_row["limit_price"] = json!("120");
    let mut stop_row = bracket_row("STOP-UUID", "BROKER-STOP", "stop", "sell", false);
    stop_row["stop_price"] = json!("95");
    let profit_order = leg(OrderType::Limit, profit, stop)
        .price(Price::from("120"))
        .build();
    let stop_order = leg(OrderType::StopMarket, stop, profit)
        .trigger_price(Price::from("95"))
        .build();

    [(profit_order, profit_row), (stop_order, stop_row)].map(|(order, mut row)| {
        let client = order.client_order_id();
        let venue = VenueOrderId::from(row["id"].as_str().unwrap());
        row["order_class"] = json!("oco");
        row["created_at"] = json!(accepted.to_rfc3339());
        cache_accepted_order(&cache, order, account, venue, accepted);
        OcoLeg { client, venue, row }
    })
}

struct OcoBroker {
    closed: tokio::sync::watch::Sender<bool>,
    listings: mpsc::UnboundedReceiver<String>,
    deletes: mpsc::UnboundedReceiver<String>,
    lookups: mpsc::UnboundedReceiver<(String, oneshot::Sender<()>)>,
}

fn oco_broker(now: UnixNanos, open: Vec<Value>, detail: Value) -> (Router, OcoBroker) {
    // The startup snapshot accounts for the share protected by the OCO.
    let bought = (now - DurationNanos::from_secs(60)).to_rfc3339();
    let mut entry = order("ENTRY", true);
    entry["created_at"] = json!(bought);
    entry["filled_at"] = json!(bought);
    entry["filled_avg_price"] = json!("100");
    let fill = json!({
        "id":"entry-fill","order_id":"ENTRY","symbol":"SPY","side":"buy",
        "qty":"1","cum_qty":"1","price":"100","transaction_time":bought
    });
    let positions = json!([{
        "symbol":"SPY","asset_class":"us_equity","side":"long","qty":"1","avg_entry_price":"100"
    }]);
    let (closed, listing) = tokio::sync::watch::channel(false);
    let (listed, listings) = mpsc::unbounded_channel();
    let (deleted, deletes) = mpsc::unbounded_channel();
    let (held, lookups) = mpsc::unbounded_channel();
    let app = periodic_broker(positions)
        .route(
            "/v2/orders",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if *listing.borrow() {
                    listed.send(q["status"].clone()).unwrap();
                    return Json(Vec::new());
                }
                let mut rows = open.clone();
                if q["status"] == "all" {
                    rows.insert(0, entry.clone());
                }
                Json(rows)
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                hold_response(&held, id).await;
                Json(detail.clone())
            })
            .delete(async move |Path(id): Path<String>| {
                deleted.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                Json(if q.get("order_id").is_none_or(|id| id == "ENTRY") {
                    json!([fill])
                } else {
                    json!([])
                })
            }),
        );
    let broker = OcoBroker {
        closed,
        listings,
        deletes,
        lookups,
    };
    (app, broker)
}

fn assert_protected_position(cache: &Cache) {
    let positions = cache.positions_refs(None, None, None, None, None);
    assert_eq!(positions.len(), 1);
    let position = &positions[0];
    assert_eq!(position.opening_order_id, ClientOrderId::from("ENTRY"));
    assert!(position.is_long());
    assert_eq!(position.quantity, Quantity::from(1));
    assert_eq!(position.trade_ids.len(), 1);
}

#[rstest]
#[case::take_profit(true)]
#[case::stop_loss(false)]
#[tokio::test]
async fn periodic_reconciliation_recovers_missing_oco_cancel(#[case] cancel_profit: bool) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let (mut node, account, mut events) = periodic_node(&http, &ws, strategy, open_order_checks(0));
    let now = get_atomic_clock_realtime().get_time_ns();
    let [profit, stop] =
        cache_oco_exits(&node, account, strategy, now - DurationNanos::from_secs(10));
    let open = vec![profit.row.clone(), stop.row.clone()];
    let (mut target, mut peer) = if cancel_profit {
        (profit, stop)
    } else {
        (stop, profit)
    };
    let requested_at = now - DurationNanos::from_millis(1);
    for (leg, time) in [(&mut target, requested_at), (&mut peer, now)] {
        leg.row["status"] = json!("canceled");
        leg.row["updated_at"] = json!(time.to_rfc3339());
    }
    let (app, mut broker) = oco_broker(now, open, peer.row.clone());
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let cache = node.kernel().cache();
    let handle = node.handle();
    let close = |row: &Value| {
        Message::text(
            json!({"stream":"trade_updates","data":{
                "event":row["status"],"order":row,"timestamp":row["updated_at"]
            }})
            .to_string(),
        )
    };
    let fixture = async {
        let mut socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let status = |id| cache.borrow().order_ref(&id).unwrap().status();
        assert_eq!(status(target.client), OrderStatus::Accepted);
        assert_eq!(status(peer.client), OrderStatus::Accepted);
        assert_protected_position(&cache.borrow());
        cancel_order(&cache, target.client, requested_at);
        assert_eq!(broker.deletes.recv().await.unwrap(), target.venue.as_str());

        // Only the requested leg's cancellation reaches the private stream.
        socket.send(close(&target.row)).await.unwrap();
        let first = events.cancels.recv().await.unwrap();
        assert_eq!(first.client_order_id, target.client);
        assert_eq!(first.venue_order_id, Some(target.venue));
        assert_eq!(first.ts_event, requested_at);
        assert!(!first.reconciliation);
        broker.closed.send(true).unwrap();

        // Only the peer's own order record confirms its cancellation.
        let (id, release) = broker.lookups.recv().await.unwrap();
        assert_eq!(broker.listings.try_recv().unwrap(), "open");
        assert_eq!(id, peer.venue.as_str());
        assert_eq!(status(target.client), OrderStatus::Canceled);
        assert_eq!(status(peer.client), OrderStatus::Accepted);
        assert!(events.cancels.try_recv().is_err());
        assert!(broker.deletes.try_recv().is_err());
        release.send(()).unwrap();
        let second = events.cancels.recv().await.unwrap();
        assert_eq!(second.client_order_id, peer.client);
        assert_eq!(second.venue_order_id, Some(peer.venue));
        assert_eq!(second.ts_event, now);
        assert!(second.reconciliation);

        // A later order on the same socket confirms the replay has been processed.
        socket.send(close(&peer.row)).await.unwrap();
        let mut marker = order("AFTER-REPLAY", false);
        marker["status"] = json!("expired");
        marker["updated_at"] = json!(now.to_rfc3339());
        socket.send(close(&marker)).await.unwrap();
        wait_until_async(
            || async {
                cache
                    .borrow()
                    .order_ref(&"AFTER-REPLAY".into())
                    .is_some_and(|order| order.status() == OrderStatus::Expired)
            },
            Duration::from_secs(3),
        )
        .await;
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .expect("OCO cancellation recovery stalled");
    result.unwrap();
    assert!(
        broker.deletes.try_recv().is_err(),
        "Unexpected extra cancel request"
    );
    assert!(
        events.cancels.try_recv().is_err(),
        "Duplicate strategy cancel"
    );
    assert!(events.fills.try_recv().is_err());
    {
        let cache = cache.borrow();
        assert_protected_position(&cache);
        for leg in [target, peer] {
            let order = cache.order_ref(&leg.client).unwrap();
            assert_eq!(order.status(), OrderStatus::Canceled);
            assert_eq!(order.venue_order_id(), Some(leg.venue));
            assert_eq!(order.filled_qty(), Quantity::from(0));
            assert!(order.trade_ids().is_empty());
        }
    }
    node.dispose();
    server.abort();
}

#[rstest]
#[case::new_uuid("new", StatusCode::OK)]
#[case::stale_absence("new", StatusCode::NOT_FOUND)]
#[case::partial_fill("partial_fill", StatusCode::OK)]
#[case::terminal("canceled", StatusCode::OK)]
#[tokio::test]
async fn targeted_lookup_preserves_newer_stream_evidence(
    #[case] event: &str,
    #[case] status: StatusCode,
) {
    let (deletes, mut canceled) = mpsc::unbounded_channel();
    let app = periodic_broker(json!([]))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                assert_eq!(id, "A");
                let mut row = order("A", false);
                row["qty"] = json!("2");
                (status, Json(row))
            })
            .delete(async move |Path(id): Path<String>| {
                deletes.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        );
    let trader = TraderId::from("TEST-001");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let id = ClientOrderId::from("A");
    let local = OrderTestBuilder::new(OrderType::Market)
        .trader_id(trader)
        .instrument_id(instrument)
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(2))
        .build();
    let strategy = local.strategy_id();
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_order(
            startup::accept_order(local, "ALPACA-001".into(), "A"),
            None,
            Some("ALPACA".into()),
            false,
        )
        .unwrap();
    let (mut client, mut socket, mut events, server) =
        connect(app, cache, CancellationToken::new()).await;
    let query = GenerateOrderStatusReport::new(
        UUID4::new(),
        0.into(),
        Some(instrument),
        Some(id),
        Some("A".into()),
        None,
        None,
    );
    let task = client.generate_order_status_report_task(&query).unwrap();
    tokio::spawn(task.collection).await.unwrap();

    let mut row = order("A", false);
    row["qty"] = json!("2");
    match event {
        "new" => {
            row["id"] = json!("B");
            row["client_order_id"] = json!("alias");
            row["replaces"] = json!("A");
        }
        "partial_fill" => {
            row["status"] = json!("partially_filled");
            row["filled_qty"] = json!("1");
        }
        _ => row["status"] = json!("canceled"),
    }
    cancels::update(&mut socket, event, &row).await;
    let deadline = Duration::from_secs(3);
    let received = tokio::time::timeout(deadline, events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        (event, received),
        ("new", ExecutionEvent::Order(OrderEventAny::Updated(_)))
            | (
                "partial_fill",
                ExecutionEvent::Order(OrderEventAny::Filled(_))
            )
            | (
                "canceled",
                ExecutionEvent::Order(OrderEventAny::Canceled(_))
            )
    ));
    assert!((task.finish)().is_err());

    if event == "new" {
        client
            .cancel_order(CancelOrder::new(
                trader,
                Some(client.client_id()),
                strategy,
                instrument,
                id,
                Some("A".into()),
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap();
        assert_eq!(
            tokio::time::timeout(deadline, canceled.recv())
                .await
                .unwrap()
                .unwrap(),
            "B"
        );
    }
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::abort(true, false)]
#[case::discard(false, false)]
#[case::accept(false, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn instrument_fill_collection_preserves_stream_delivery(
    #[case] abort: bool,
    #[case] accept: bool,
) {
    let (held, mut pending) = mpsc::unbounded_channel();
    let app = periodic_broker(json!([]))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert!(!q.contains_key("order_id"));
                hold_response(&held, ()).await;
                Json(json!([{
                    "id":"activity", "order_id":"TARGET", "symbol":"SPY", "side":"buy",
                    "qty":"1", "cum_qty":"1", "price":"500", "transaction_time":TS,
                }]))
            }),
        );
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = cache_spy(&cache);
    let local = ClientOrderId::from("TARGET");
    let cached = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(instrument)
        .client_order_id(local)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .build();
    cache_accepted_order(
        &cache,
        cached,
        "ALPACA-001".into(),
        "TARGET".into(),
        TS.parse().unwrap(),
    );
    let (mut client, mut socket, mut events, server) =
        connect(app, cache, CancellationToken::new()).await;

    let cmd = instrument_fill_query(instrument);
    let task = client.generate_fill_reports_task(&cmd).unwrap();
    let caller = std::thread::current().id();
    let deadline = Duration::from_secs(3);

    let worker = tokio::spawn(async move {
        assert_ne!(std::thread::current().id(), caller);
        task.collection.await;
    });
    let ((), release) = tokio::time::timeout(deadline, pending.recv())
        .await
        .unwrap()
        .unwrap();

    let report = if abort {
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        let _ = release.send(());
        assert!((task.finish)().is_err());
        None
    } else {
        release.send(()).unwrap();
        tokio::time::timeout(deadline, worker)
            .await
            .unwrap()
            .unwrap();

        if accept {
            let reports = (task.finish)().unwrap();
            assert_eq!(reports.len(), 1);
            Some(reports[0].trade_id)
        } else {
            drop(task.finish);
            None
        }
    };

    assert!(events.try_recv().is_err());
    let row = order("TARGET", true);
    cancels::update(&mut socket, "fill", &row).await;
    cancels::update(&mut socket, "fill", &row).await;
    stream_update(&mut socket, "BARRIER", false).await;
    let mut next = async || {
        tokio::time::timeout(deadline, events.recv())
            .await
            .unwrap()
            .unwrap()
    };
    let ExecutionEvent::Order(OrderEventAny::Filled(fill)) = next().await else {
        panic!("Expected private-stream fill");
    };
    assert_eq!(fill.client_order_id, local);
    assert_eq!(fill.last_qty, Quantity::from(1));
    if let Some(trade_id) = report {
        assert_eq!(trade_id, fill.trade_id);
    }
    assert!(
        matches!(next().await, ExecutionEvent::Report(ExecutionReport::Order(report))
        if report.venue_order_id.as_str() == "BARRIER")
    );

    client.disconnect().await.unwrap();
    server.abort();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FillCheck {
    Bulk,
    Detail,
    Position,
}

#[rstest]
#[case::empty_fill_page(FillCheck::Detail, Some(StatusCode::OK), false, false)]
#[case::fill_read_503(FillCheck::Detail, Some(StatusCode::SERVICE_UNAVAILABLE), false, false)]
#[case::ws_first(FillCheck::Bulk, None, true, true)]
#[case::managed_bulk(FillCheck::Bulk, None, false, true)]
#[case::managed_detail(FillCheck::Detail, None, false, true)]
#[case::position_discrepancy(FillCheck::Position, None, false, true)]
#[case::position_ws_first(FillCheck::Position, None, true, true)]
#[tokio::test]
async fn periodic_reconciliation_recovers_fills_once(
    #[case] check: FillCheck,
    #[case] first_empty_response: Option<StatusCode>,
    #[case] ws_first: bool,
    #[case] managed: bool,
) {
    let detail = check == FillCheck::Detail;
    let position = check == FillCheck::Position;
    let now = get_atomic_clock_realtime().get_time_ns();
    let submitted = now
        .saturating_sub(DurationNanos::from_secs(10))
        .to_rfc3339();
    let mut target = order("TARGET", false);
    target["qty"] = json!("2");
    target["created_at"] = json!(submitted);
    let mut resting = order("RESTING", false);
    resting["type"] = json!("limit");
    resting["time_in_force"] = json!("gtc");
    resting["limit_price"] = json!("450");
    resting["created_at"] = json!(submitted);
    let mut filled = target.clone();
    filled["status"] = json!(if detail {
        "canceled"
    } else {
        "partially_filled"
    });
    filled["filled_qty"] = json!("1");
    filled["filled_avg_price"] = json!("500");
    filled["updated_at"] = json!(now.to_rfc3339());
    let mut replay = filled.clone();
    replay["status"] = json!("partially_filled");
    let rest = filled.clone();
    let mut resting_canceled = resting.clone();
    resting_canceled["status"] = json!("canceled");
    resting_canceled["updated_at"] = json!(now.to_rfc3339());
    let fill = json!({"id":"actual-fill","order_id":"TARGET","symbol":"SPY","qty":"1",
        "side":"buy","cum_qty":"1","price":"500","transaction_time": now.to_rfc3339()});
    let phase = Arc::new(AtomicBool::new(false));
    let listing_phase = phase.clone();
    let sweeps = Arc::new(AtomicUsize::new(0));
    let listing_count = Arc::clone(&sweeps);
    let position_count = Arc::clone(&sweeps);
    let position_phase = phase.clone();
    let fill_phase = phase.clone();
    let queries = Arc::new(AtomicUsize::new(0));
    let fill_queries = queries.clone();
    let details = Arc::new(AtomicUsize::new(0));
    let detail_queries = details.clone();
    let (held, mut holding) = mpsc::unbounded_channel();
    let (del, mut deleted) = mpsc::unbounded_channel();
    let status_held = held.clone();
    let app = account_routes()
        .route(
            "/v2/positions",
            get(async move || {
                if position && position_phase.load(Ordering::SeqCst) {
                    position_count.fetch_add(1, Ordering::SeqCst);
                    Json(json!([{
                        "symbol":"SPY", "asset_class":"us_equity", "side":"long",
                        "qty":"1", "avg_entry_price":"500"
                    }]))
                } else {
                    Json(json!([]))
                }
            }),
        )
        .route(
            "/v2/orders",
            get(move || {
                let rows = if listing_phase.load(Ordering::SeqCst) {
                    listing_count.fetch_add(1, Ordering::SeqCst);
                    if detail {
                        vec![resting.clone()]
                    } else {
                        vec![filled.clone(), resting.clone()]
                    }
                } else {
                    vec![target.clone(), resting.clone()]
                };
                async move { Json(rows) }
            }),
        )
        .route(
            "/v2/orders/TARGET",
            get(move || {
                let rest = rest.clone();
                let n = detail_queries.fetch_add(1, Ordering::SeqCst);
                let status_held = status_held.clone();
                async move {
                    if n == 0 {
                        hold_response(&status_held, "GET").await;
                    }
                    Json(rest)
                }
            }),
        )
        .route(
            "/v2/orders/RESTING",
            axum::routing::delete(move || {
                del.send(()).unwrap();
                async { StatusCode::NO_CONTENT }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let fill = fill.clone();
                let held = held.clone();
                let queries = fill_queries.clone();
                async move {
                    if position && fill_phase.load(Ordering::SeqCst) {
                        assert!(!q.contains_key("order_id"));
                        assert!(q.contains_key("after") && q.contains_key("until"));
                    } else if let Some(id) = q.get("order_id") {
                        assert_eq!(id, "TARGET");
                        assert!(!q.contains_key("after"));
                    } else {
                        return (StatusCode::OK, Json(vec![]));
                    }
                    let attempt = queries.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 || (attempt == 1 && first_empty_response.is_some()) {
                        hold_response(&held, "FILL").await;
                    }
                    if attempt == 0
                        && let Some(status) = first_empty_response
                    {
                        return (status, Json(vec![]));
                    }
                    (StatusCode::OK, Json(vec![fill]))
                }
            }),
        );
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy_id = StrategyId::from("PERIODIC-001");
    let checks = if position {
        LiveExecutionEngineConfig {
            reconciliation_startup_delay_secs: 0.0,
            position_check_interval_secs: Some(0.1),
            position_check_threshold_ms: 0,
            ..LiveExecutionEngineConfig::default()
        }
    } else {
        open_order_checks(0)
    };
    let (mut node, account, events) = periodic_node(&http, &ws, strategy_id, checks);
    let mut recv = events.fills;
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let cache = node.kernel().cache();
    if managed {
        let instrument = cache_spy(&cache);
        for (id, qty) in [("TARGET", 2_u32), ("RESTING", 1)] {
            let mut builder = OrderTestBuilder::new(if id == "RESTING" {
                OrderType::Limit
            } else {
                OrderType::Market
            });
            if id == "RESTING" {
                builder
                    .price(Price::from("450.00"))
                    .time_in_force(TimeInForce::Gtc);
            }
            let cached = builder
                .instrument_id(instrument)
                .trader_id(TraderId::from("TRADER-001"))
                .strategy_id(strategy_id)
                .client_order_id(ClientOrderId::from(id))
                .quantity(Quantity::from(qty))
                .build();
            cache_accepted_order(&cache, cached, account, id.into(), now);
        }
    }
    let fixture = async {
        let mut socket = accept_private(&ws).await;
        while !handle.is_running() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            cache
                .borrow()
                .order(&ClientOrderId::from("TARGET"))
                .unwrap()
                .filled_qty(),
            Quantity::from(0)
        );
        phase.store(true, Ordering::SeqCst);
        let (step, release) = holding.recv().await.unwrap();
        assert_eq!(step, if detail { "GET" } else { "FILL" });
        cancel_order(&cache, "RESTING".into(), now);
        tokio::time::timeout(Duration::from_secs(2), deleted.recv())
            .await
            .expect("cancel blocked by report")
            .unwrap();
        assert!(recv.try_recv().is_err());
        let stream_message = |event: &str, row: &Value| {
            Message::text(json!({
          "stream": "trade_updates",
          "data": {"event": event, "order": row, "timestamp": now.to_rfc3339(), "qty": "1", "price": "500"}
      }).to_string())
        };
        let sweeps_before_release = sweeps.load(Ordering::SeqCst);
        let stream_fill = if ws_first {
            socket
                .send(stream_message("partial_fill", &replay))
                .await
                .unwrap();
            Some(recv.recv().await.unwrap())
        } else {
            None
        };
        release.send(()).unwrap();
        if detail {
            let (step, release) = holding.recv().await.unwrap();
            assert_eq!(step, "FILL");
            release.send(()).unwrap();
        }
        if first_empty_response.is_some() {
            let (step, release) = holding.recv().await.unwrap();
            assert_eq!(step, "FILL");
            assert!(recv.try_recv().is_err());
            let order = cache
                .borrow()
                .order(&ClientOrderId::from("TARGET"))
                .unwrap()
                .clone();
            assert_eq!(order.status(), OrderStatus::Accepted);
            assert_eq!(order.filled_qty(), Quantity::from(0));
            release.send(()).unwrap();
        }
        let first = if let Some(fill) = stream_fill {
            fill
        } else {
            recv.recv().await.unwrap()
        };
        assert_eq!(first.reconciliation, !ws_first);
        assert_eq!(first.last_qty, Quantity::from(1));
        assert_eq!(first.last_px, Price::from("500"));
        assert_eq!(first.venue_order_id, VenueOrderId::from("TARGET"));

        // The next sweep starts after the slow report has been applied.
        if ws_first {
            while sweeps.load(Ordering::SeqCst) == sweeps_before_release {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        assert_eq!(
            details.load(Ordering::SeqCst),
            if detail {
                1 + usize::from(first_empty_response.is_some())
            } else {
                0
            }
        );
        assert_eq!(
            queries.load(Ordering::SeqCst),
            1 + usize::from(first_empty_response.is_some())
        );

        socket
            .send(stream_message("partial_fill", &replay))
            .await
            .unwrap();
        socket
            .send(stream_message("canceled", &resting_canceled))
            .await
            .unwrap();
        while cache
            .borrow()
            .order(&ClientOrderId::from("RESTING"))
            .unwrap()
            .status()
            != OrderStatus::Canceled
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            recv.try_recv().is_err(),
            "Replay produced another strategy fill"
        );
        {
            let c = cache.borrow();
            let order = c.order(&ClientOrderId::from("TARGET")).unwrap();
            assert_eq!(order.trade_ids(), vec![&first.trade_id]);
            assert_eq!(order.filled_qty(), Quantity::from(1));
            assert_eq!(
                order.status(),
                if detail {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::PartiallyFilled
                }
            );
            let position = c.positions_open(None, Some(&order.instrument_id()), None, None, None);
            assert_eq!(position.len(), 1);
            assert_eq!(position[0].quantity, Quantity::from(1));
        }
        handle.stop();
        socket
    };
    let (res, _socket) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    res.unwrap();
    node.dispose();
    server.abort();
}

#[rstest]
#[tokio::test]
async fn imported_replace_advances_on_bulk_confirmation(#[values(false, true)] prior_fill: bool) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut node, _, _events) =
        periodic_node(&http, &ws, "PERIODIC-001".into(), open_order_checks(0));
    let cache = node.kernel().cache();
    let now = get_atomic_clock_realtime().get_time_ns();
    let time = move |secs| (now - DurationNanos::from_secs(secs)).to_rfc3339();
    let (confirm, confirmed) = tokio::sync::watch::channel(false);
    let (cancel, mut canceled) = mpsc::unbounded_channel();
    let row = |id: &str, status: &str, price: &str, age| {
        json!({
            "id":id, "client_order_id":id, "symbol":"SPY", "asset_class":"us_equity",
            "type":"limit", "side":"buy", "time_in_force":"day", "qty":"2", "limit_price":price,
            "status":status, "created_at":time(age), "filled_qty":if prior_fill {"1"} else {"0"},
        })
    };
    let mut b = row("B", "pending_replace", "501", 2);
    b["replaced_by"] = json!("C");
    let mut c = row(
        "C",
        if prior_fill {
            "partially_filled"
        } else {
            "new"
        },
        "502",
        0,
    );
    c["replaces"] = json!("B");
    let mut positions = Vec::new();
    let mut fills = Vec::new();
    let mut history = Vec::new();
    if prior_fill {
        let mut a = row("A", "replaced", "500", 5);
        a["replaced_by"] = json!("B");
        b["replaces"] = json!("A");
        history.push(a);
        fills.push(
            json!({"id":"early","order_id":"A","symbol":"SPY","side":"buy",
            "qty":"1","cum_qty":"1","price":"500","transaction_time":time(4)}),
        );
        positions.push(
            json!({"symbol":"SPY","asset_class":"us_equity","side":"long",
            "qty":"1","avg_entry_price":"500"}),
        );
    }
    let app = periodic_broker(json!(positions))
        .route(
            "/v2/orders",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if *confirmed.borrow() {
                    return Json(vec![c]);
                }
                let mut rows = if q["status"] == "all" {
                    history
                } else {
                    Vec::new()
                };
                rows.push(b);
                Json(rows)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move || Json(fills)),
        )
        .route(
            "/v2/orders/{id}",
            axum::routing::delete(async move |Path(id): Path<String>| {
                cancel.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let broker = async {
        let socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let local = ClientOrderId::from("B");
        if prior_fill {
            let cache = cache.borrow();
            let order = cache.order_ref(&local).unwrap();
            assert_eq!(
                order.venue_order_ids(),
                vec![&VenueOrderId::from("A"), &VenueOrderId::from("B")]
            );
            assert_eq!(order.filled_qty(), Quantity::from(1));
            assert!(order.events_ref().iter().any(|event| matches!(
                event, OrderEventAny::Filled(fill) if fill.venue_order_id == VenueOrderId::from("A")
            )));
        }
        confirm.send(true).unwrap();
        wait_until_async(
            || async {
                cache.borrow().order_ref(&local).unwrap().venue_order_id() == Some("C".into())
            },
            Duration::from_secs(3),
        )
        .await;
        cancel_order(&cache, local, now);
        assert_eq!(canceled.recv().await.unwrap(), "C");
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    result.unwrap();
    node.dispose();
    server.abort();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PredecessorRead {
    Complete,
    Retry,
    StreamFill,
    ReplaceAgain,
    RestOnly,
    RestRetry,
}

#[rstest]
#[case::managed_detail(true, true, PredecessorRead::Complete)]
#[case::claimed_detail(true, false, PredecessorRead::Retry)]
#[case::managed_bulk(false, true, PredecessorRead::Complete)]
#[case::claimed_bulk(false, false, PredecessorRead::Complete)]
#[case::rest_confirmation(false, true, PredecessorRead::RestOnly)]
#[case::rest_confirmation_before_activities(false, true, PredecessorRead::RestRetry)]
#[case::concurrent_stream_fill(true, true, PredecessorRead::StreamFill)]
#[case::concurrent_replace(false, true, PredecessorRead::ReplaceAgain)]
#[tokio::test]
async fn periodic_reconciliation_recovers_predecessor_fill(
    #[case] detail: bool,
    #[case] managed: bool,
    #[case] read: PredecessorRead,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let strategy = StrategyId::from("PERIODIC-001");
    let threshold = if !detail && !managed {
        LiveExecutionEngineConfig::default().open_check_threshold_ms
    } else {
        0
    };
    let (mut node, account, events) =
        periodic_node(&http, &ws, strategy, open_order_checks(threshold));
    let mut fills = events.fills;
    let cache = node.kernel().cache();
    let local = ClientOrderId::from("A");
    let instrument = InstrumentId::from("SPY.ALPACA");
    if managed {
        cache_spy(&cache);
        let original = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(node.kernel().trader_id())
            .strategy_id(strategy)
            .instrument_id(instrument)
            .client_order_id(local)
            .side(OrderSide::Buy)
            .price(Price::from("500"))
            .quantity(Quantity::from(3))
            .build();
        cache
            .borrow_mut()
            .add_order(
                startup::accept_order(original, account, "A"),
                None,
                Some("ALPACA".into()),
                false,
            )
            .unwrap();
    }

    let now = get_atomic_clock_realtime().get_time_ns();
    let row = move |id: &str, status: &str, filled: &str| {
        let mut row = order(id, false);
        row["type"] = json!("limit");
        row["limit_price"] = json!(if id == "A" { "500" } else { "501" });
        row["qty"] = json!("3");
        row["created_at"] = json!((now - DurationNanos::from_secs(10)).to_rfc3339());
        row["updated_at"] = json!(now.to_rfc3339());
        row["status"] = json!(status);
        row["filled_qty"] = json!(filled);
        if id == "B" {
            row["replaces"] = json!("A");
        } else if id == "C" {
            row["replaces"] = json!("B");
            row["limit_price"] = json!("502");
        }
        if status == "replaced" {
            row["replaced_by"] = json!(if id == "A" { "B" } else { "C" });
        }
        row
    };
    let (phase, listing) = tokio::sync::watch::channel(false);
    let lookup = listing.clone();
    let (reads, mut requests) = mpsc::unbounded_channel();
    let first = Arc::new(AtomicBool::new(true));
    let (held, mut holding) = mpsc::unbounded_channel();
    let replace_again = read == PredecessorRead::ReplaceAgain;
    let current = if replace_again { "C" } else { "B" };
    let replaced = Arc::new(AtomicBool::new(false));
    let advanced = replaced.clone();
    let (cancel, mut canceled) = mpsc::unbounded_channel();
    let app = periodic_broker(json!([]))
        .route(
            "/v2/orders",
            get(async move || {
                Json(if !*listing.borrow() {
                    vec![row("A", "new", "0")]
                } else if detail {
                    Vec::new()
                } else if advanced.load(Ordering::SeqCst) {
                    vec![row("C", "partially_filled", "2")]
                } else {
                    vec![row("B", "partially_filled", "2")]
                })
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                // A probe can follow the stream confirmation before the next bulk listing
                if id == "B" && detail {
                    lookup.clone().wait_for(|ready| *ready).await.unwrap();
                }
                Json(match id.as_str() {
                    "A" if !*lookup.borrow() => row("A", "new", "0"),
                    "A" => row("A", "replaced", "1"),
                    "B" if detail => row("B", "canceled", "2"),
                    "B" if replace_again => row("B", "replaced", "2"),
                    _ => panic!("Unexpected order lookup for {id}"),
                })
            })
            .delete(async move |Path(id): Path<String>| {
                cancel.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                let Some(id) = q.get("order_id") else {
                    return Ok(Json(json!([])));
                };
                reads.send(id.clone()).unwrap();
                if id == "A" && first.swap(false, Ordering::SeqCst) {
                    match read {
                        PredecessorRead::Complete | PredecessorRead::RestOnly => {}
                        PredecessorRead::Retry | PredecessorRead::RestRetry => {
                            return Err(StatusCode::SERVICE_UNAVAILABLE);
                        }
                        _ => hold_response(&held, "A").await,
                    }
                }
                let (cumulative, price, time) = match id.as_str() {
                    "A" => ("1", "500", now - DurationNanos::from_secs(1)),
                    "B" => ("2", "501", now),
                    _ => panic!("Unexpected fill query for {id}"),
                };
                let fill = json!({"id":id, "order_id":id, "symbol":"SPY", "side":"buy", "qty":"1",
                "cum_qty":cumulative, "price":price, "transaction_time":time.to_rfc3339()});
                Ok(Json(json!([fill, fill])))
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let handle = node.handle();
    let fixture = async {
        let mut socket = accept_private(&ws).await;
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
        let update = |event: &str, order: Value| {
            Message::text(
                json!({
                    "stream":"trade_updates", "data":{"event":event, "order":order,
                        "timestamp":now.to_rfc3339(), "qty":"1", "price":"500"}
                })
                .to_string(),
            )
        };

        if !matches!(read, PredecessorRead::RestOnly | PredecessorRead::RestRetry) {
            socket
                .send(update("new", row("B", "partially_filled", "1")))
                .await
                .unwrap();
            wait_until_async(
                || async {
                    cache.borrow().order_ref(&local).unwrap().venue_order_id() == Some("B".into())
                },
                Duration::from_secs(3),
            )
            .await;
        }
        phase.send(true).unwrap();
        let late = update("partial_fill", row("A", "partially_filled", "1"));
        if matches!(
            read,
            PredecessorRead::ReplaceAgain | PredecessorRead::StreamFill
        ) {
            let (_, release) = holding.recv().await.unwrap();
            if replace_again {
                socket
                    .send(update("new", row("C", "partially_filled", "2")))
                    .await
                    .unwrap();
                wait_until_async(
                    || async {
                        cache.borrow().order_ref(&local).unwrap().venue_order_id()
                            == Some("C".into())
                    },
                    Duration::from_secs(3),
                )
                .await;
                replaced.store(true, Ordering::SeqCst);
            } else {
                socket.send(late.clone()).await.unwrap();
                wait_until_async(
                    || async {
                        cache.borrow().order_ref(&local).unwrap().filled_qty() == Quantity::from(1)
                    },
                    Duration::from_secs(3),
                )
                .await;
            }
            release.send(()).unwrap();
        }
        let first = fills.recv().await.unwrap();
        if read == PredecessorRead::RestRetry {
            assert_eq!(first.venue_order_id, VenueOrderId::from("B"));
            cancel_order(&cache, local, now);
            assert_eq!(canceled.recv().await.unwrap(), current);
        }
        let mut actual = [first, fills.recv().await.unwrap()];
        actual.sort_by_key(|fill| fill.ts_event);
        for (fill, id, px) in [(&actual[0], "A", "500"), (&actual[1], "B", "501")] {
            assert_eq!(fill.client_order_id, local);
            assert_eq!(fill.venue_order_id, VenueOrderId::from(id));
            assert_eq!(fill.last_qty, Quantity::from(1));
            assert_eq!(fill.last_px, Price::from(px));
            assert!(fill.reconciliation);
        }

        // A late copy on the old UUID cannot charge the strategy twice or retarget the order
        socket.send(late).await.unwrap();
        if !detail {
            if read != PredecessorRead::RestRetry {
                cancel_order(&cache, local, now);
                assert_eq!(canceled.recv().await.unwrap(), current);
            }
            socket
                .send(update("canceled", row(current, "canceled", "2")))
                .await
                .unwrap();
        }
        wait_until_async(
            || async {
                cache.borrow().order_ref(&local).unwrap().status() == OrderStatus::Canceled
            },
            Duration::from_secs(3),
        )
        .await;
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    result.unwrap();
    let queries: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    let expected = match read {
        PredecessorRead::Retry => vec!["A", "B", "A", "B"],
        PredecessorRead::RestRetry => vec!["A", "B", "A"],
        PredecessorRead::ReplaceAgain => vec!["A", "A", "B"],
        _ => vec!["A", "B"],
    };
    assert_eq!(queries, expected);
    assert!(fills.try_recv().is_err());
    {
        let cache = cache.borrow();
        let order = cache.order_ref(&local).unwrap();
        assert_eq!(order.venue_order_id(), Some(current.into()));
        assert_eq!(order.trade_ids().len(), 2);
        assert_eq!(order.filled_qty(), Quantity::from(2));
        let positions = cache.positions_open(None, Some(&instrument), None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].quantity, Quantity::from(2));
    }
    node.dispose();
    server.abort();
}
