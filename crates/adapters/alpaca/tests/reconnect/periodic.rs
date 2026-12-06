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

//! End-to-end coverage for periodic order reconciliation on an active private stream.

use std::sync::atomic::AtomicUsize;

use nautilus_alpaca::factories::AlpacaExecutionClientFactory;
use nautilus_common::{
    actor::DataActor,
    messages::execution::{CancelOrder, TradingCommand},
    msgbus::{self, MessagingSwitchboard},
};
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
};
use nautilus_model::{
    events::OrderFilled,
    identifiers::{StrategyId, VenueOrderId},
    instruments::{Equity, InstrumentAny, stubs::equity_aapl},
    orders::stubs::TestOrderEventStubs,
};
use nautilus_trading::{StrategyConfig, StrategyCore, nautilus_strategy};

use super::*;

#[derive(Debug)]
struct FillObserver {
    core: StrategyCore,
    fills: mpsc::UnboundedSender<OrderFilled>,
}

nautilus_strategy!(FillObserver, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        Some(vec![InstrumentId::from("SPY.ALPACA")])
    }

    fn on_order_filled(&mut self, fill: &OrderFilled) {
        self.fills.send(fill.clone()).unwrap();
    }
});

impl DataActor for FillObserver {}

async fn hold_response(
    requests: &mpsc::UnboundedSender<(&'static str, oneshot::Sender<()>)>,
    endpoint: &'static str,
) {
    let (release, wait) = oneshot::channel();
    requests.send((endpoint, release)).unwrap();
    wait.await.unwrap();
}

#[rstest]
#[case::empty_fill_page(true, Some(StatusCode::OK), false, false)]
#[case::fill_read_503(true, Some(StatusCode::SERVICE_UNAVAILABLE), false, false)]
#[case::ws_first(false, None, true, true)]
#[case::managed_bulk(false, None, false, true)]
#[case::managed_detail(true, None, false, true)]
#[tokio::test]
async fn periodic_reconciliation_recovers_fills_once(
    #[case] detail: bool,
    #[case] first_empty_response: Option<StatusCode>,
    #[case] ws_first: bool,
    #[case] managed: bool,
) {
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
    let listings = Arc::new(AtomicUsize::new(0));
    let listing_count = Arc::clone(&listings);
    let queries = Arc::new(AtomicUsize::new(0));
    let fill_queries = queries.clone();
    let details = Arc::new(AtomicUsize::new(0));
    let detail_queries = details.clone();
    let (held, mut holding) = mpsc::unbounded_channel();
    let (del, mut deleted) = mpsc::unbounded_channel();
    let status_held = held.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number":"TEST","currency":"USD","cash":"10000"}))
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/assets/SPY",
            get(|| async {
                Json(json!({"symbol":"SPY","class":"us_equity",
        "exchange":"ARCA","status":"active","tradable":true,"fractionable":false}))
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
                    if let Some(id) = q.get("order_id") {
                        assert_eq!(id, "TARGET");
                        assert!(!q.contains_key("after"));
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
                    } else {
                        (StatusCode::OK, Json(vec![]))
                    }
                }
            }),
        );
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let account = config.account_id;
    let client_id = ClientId::from("ALPACA");
    let strategy_id = StrategyId::from("PERIODIC-001");
    let node_config = LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..LiveNodeConfig::default()
    };
    let mut node = LiveNodeBuilder::from_config(node_config)
        .unwrap()
        .with_exec_engine_config(LiveExecutionEngineConfig {
            reconciliation_startup_delay_secs: 0.0,
            open_check_interval_secs: Some(0.1),
            open_check_threshold_ms: 0,
            open_check_missing_retries: 1,
            single_order_query_delay_ms: 0,
            ..LiveExecutionEngineConfig::default()
        })
        .add_exec_client(
            Some("ALPACA".into()),
            Box::new(AlpacaExecutionClientFactory),
            Box::new(config),
        )
        .unwrap()
        .build()
        .unwrap();
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let (fills, mut recv) = mpsc::unbounded_channel();
    node.add_strategy(FillObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy_id),
            ..StrategyConfig::default()
        }),
        fills,
    })
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache();
    if managed {
        let instrument = InstrumentId::from("SPY.ALPACA");
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::Equity(Equity {
                id: instrument,
                raw_symbol: instrument.symbol,
                ..equity_aapl()
            }))
            .unwrap();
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
            let mut cached = builder
                .instrument_id(instrument)
                .trader_id(TraderId::from("TRADER-001"))
                .strategy_id(strategy_id)
                .client_order_id(ClientOrderId::from(id))
                .quantity(Quantity::from(qty))
                .build();
            cached
                .apply(TestOrderEventStubs::submitted(&cached, account))
                .unwrap();
            let OrderEventAny::Accepted(mut acceptance) =
                TestOrderEventStubs::accepted(&cached, account, VenueOrderId::from(id))
            else {
                unreachable!("Expected cached order acceptance");
            };
            acceptance.ts_event = now;
            acceptance.ts_init = now;
            cached.apply(OrderEventAny::Accepted(acceptance)).unwrap();
            cache
                .borrow_mut()
                .add_order(cached, None, Some(client_id), false)
                .unwrap();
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
        let cmd = {
            let cache = cache.borrow();
            let resting = cache.order(&ClientOrderId::from("RESTING")).unwrap();
            CancelOrder::new(
                resting.trader_id(),
                Some(client_id),
                resting.strategy_id(),
                resting.instrument_id(),
                resting.client_order_id(),
                resting.venue_order_id(),
                UUID4::new(),
                now,
                None,
                None,
            )
        };
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::CancelOrder(cmd),
        );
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
        let listing_before_release = listings.load(Ordering::SeqCst);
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
        assert_eq!(first.venue_order_id, VenueOrderId::from("TARGET"));

        // The next sweep starts after the slow report has been applied.
        if ws_first {
            while listings.load(Ordering::SeqCst) == listing_before_release {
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
