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

//! Tests recovery of cached orders and positions through native Alpaca connections.

use std::{
    cell::RefCell,
    collections::HashMap,
    rc::Rc,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
};
use futures_util::SinkExt;
use nautilus_alpaca::{
    common::{ALPACA_EXTENDED_HOURS_TAG, ALPACA_VENUE, enums::AlpacaEnvironment},
    config::{AlpacaDataClientConfig, AlpacaExecutionClientConfig},
    execution::{
        AlpacaExecutionClient,
        fees::{AlpacaFeeSyncSettings, AlpacaFeeSyncUpdate},
    },
    factories::{AlpacaDataClientFactory, AlpacaExecutionClientFactory},
};
use nautilus_common::{
    actor::DataActor,
    cache::Cache,
    clients::ExecutionClient,
    live::runner::{set_data_event_sender, set_exec_event_sender},
    messages::{ExecutionEvent, ExecutionReport},
    msgbus::{self, ShareableMessageHandler},
};
use nautilus_core::{DurationNanos, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{
    ExecutionClientCore,
    builder::LiveNodeBuilder,
    config::LiveNodeConfig,
    execution::{config::ExecutionManagerConfig, manager::ExecutionManager},
    node::LiveNodeHandle,
    runner::AsyncRunner,
    testing::ExecutionHarness,
};
use nautilus_model::{
    accounts::Account,
    data::{CustomData, Data, QuoteTick},
    enums::{
        AccountType, ContingencyType, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce,
        TrailingOffsetType, TriggerType,
    },
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        TradeId, TraderId, VenueOrderId,
    },
    instruments::{InstrumentAny, stubs::equity_aapl},
    orders::{Order, OrderAny, OrderTestBuilder, stubs::TestOrderEventStubs},
    position::Position,
    reports::ExecutionMassStatus,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};
use rstest::rstest;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_tungstenite::tungstenite::Message;

use super::{accept_private, equity_status::subscribed_sip, order, stream_update};

#[path = "pending_cancel.rs"]
mod pending_cancel;

#[derive(Debug)]
struct ExtendedStopStrategy {
    core: StrategyCore,
    order: Option<OrderAny>,
}

nautilus_strategy!(ExtendedStopStrategy);

impl DataActor for ExtendedStopStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        if let Some(order) = self.order.take() {
            self.submit_order(order, None, Some(ClientId::from("ALPACA")), None)?;
        }
        Ok(())
    }
}

#[rstest]
#[case::default(OrderType::StopLimit, TimeInForce::Day, TriggerType::Default)]
#[case::bid_ask(OrderType::StopLimit, TimeInForce::Day, TriggerType::BidAsk)]
#[case::trailing(OrderType::TrailingStopLimit, TimeInForce::Gtc, TriggerType::BidAsk)]
#[tokio::test]
async fn restores_emulated_extended_hours_then_sends_limit(
    #[case] order_type: OrderType,
    #[case] time_in_force: TimeInForce,
    #[case] trigger: TriggerType,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", http.local_addr().unwrap());
    let data = AlpacaDataClientConfig::builder()
        .api_key("test".into())
        .api_secret("test".into())
        .base_url_http(origin.clone())
        .base_url_http_trading(origin.clone())
        .base_url_ws_public(format!("ws://{}", market.local_addr().unwrap()))
        .update_instruments_interval_mins(0)
        .build();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(origin)
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();

    let (orders_tx, mut posts) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/assets", get(|| async {
            Json(json!([{"symbol":"AAPL","class":"us_equity","exchange":"NASDAQ","status":"active","tradable":true,"fractionable":true}]))
        }))
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number":"TEST","currency":"USD","cash":"10000"}))
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            post(async move |Json(body): Json<Value>| {
                let mut response = order("PAPER-STOP", false);
                response["symbol"] = body["symbol"].clone();
                response["type"] = body["type"].clone();
                response["side"] = body["side"].clone();
                response["time_in_force"] = body["time_in_force"].clone();
                response["limit_price"] = body["limit_price"].clone();
                response["extended_hours"] = body["extended_hours"].clone();
                response["created_at"] =
                    json!(get_atomic_clock_realtime().get_time_ns().to_rfc3339());
                orders_tx.send((body, response.clone())).unwrap();
                Json(response)
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());

    let instrument_id = InstrumentId::from("AAPL.ALPACA");
    let instrument = InstrumentAny::Equity(nautilus_model::instruments::Equity {
        id: instrument_id,
        ..equity_aapl()
    });
    let client_id = ClientId::from("ALPACA");
    let strategy_id = StrategyId::from("RECOVERY-001");
    let order_id = ClientOrderId::from("PAPER-STOP");

    // Replay the order events into a fresh node without carrying the submit command
    let mut serialized_events: Option<Vec<u8>> = None;
    for restart in [false, true] {
        let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
            delay_post_stop: Duration::ZERO,
            ..Default::default()
        })
        .unwrap()
        .with_reconciliation(false)
        .add_data_client(
            None,
            Box::new(AlpacaDataClientFactory),
            Box::new(data.clone()),
        )
        .unwrap()
        .add_exec_client(
            Some(client_id.to_string()),
            Box::new(AlpacaExecutionClientFactory),
            Box::new(config.clone()),
        )
        .unwrap()
        .build()
        .unwrap();
        let cache = node.kernel().cache();
        cache
            .borrow_mut()
            .add_instrument(instrument.clone())
            .unwrap();

        let pending = if let Some(bytes) = serialized_events.take() {
            let events: Vec<OrderEventAny> = serde_json::from_slice(&bytes).unwrap();
            let restored = OrderAny::from_events(events).unwrap();
            cache
                .borrow_mut()
                .add_order(restored, None, Some(client_id), false)
                .unwrap();
            None
        } else {
            let mut builder = OrderTestBuilder::new(order_type);
            builder
                .trader_id(node.kernel().trader_id())
                .strategy_id(strategy_id)
                .instrument_id(instrument_id)
                .client_order_id(order_id)
                .side(OrderSide::Sell)
                .quantity(Quantity::from(1))
                .price(Price::from("2.40"))
                .trigger_price(Price::from("2.50"))
                .time_in_force(time_in_force)
                .tags(vec![ALPACA_EXTENDED_HOURS_TAG.into()])
                .emulation_trigger(trigger);
            if order_type == OrderType::TrailingStopLimit {
                builder
                    .trailing_offset(Decimal::new(5, 1))
                    .limit_offset(Decimal::ONE)
                    .trailing_offset_type(TrailingOffsetType::Price);
            }
            Some(builder.build())
        };
        node.add_strategy(ExtendedStopStrategy {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                ..Default::default()
            }),
            order: pending,
        })
        .unwrap();

        let handle = node.handle();
        let broker = async {
            let (mut socket, mut sip) =
                tokio::join!(accept_private(&ws), subscribed_sip(&market, "quotes"));
            while !handle.is_running()
                || !cache
                    .borrow()
                    .order(&order_id)
                    .is_some_and(|order| order.status() == OrderStatus::Emulated)
            {
                tokio::task::yield_now().await;
            }
            assert!(posts.try_recv().is_err());

            if restart {
                let now = get_atomic_clock_realtime().get_time_ns();
                let quote = |bid: f64, size: u32| {
                    json!({
                        "T":"q","S":"AAPL","bp":bid,"bs":size,"ap":3.10,"as":5,
                        "t":now.to_rfc3339()
                    })
                };
                // The final safe bid is a processing barrier after the withdrawal in the same frame.
                let before = json!([quote(3.00, 5), quote(0.00, 0), quote(3.01, 5)]);
                sip.send(Message::text(before.to_string())).await.unwrap();
                let barrier_bid = Price::from("3.01");
                while cache
                    .borrow()
                    .quote(&instrument_id)
                    .is_none_or(|q| q.bid_price != barrier_bid)
                {
                    tokio::task::yield_now().await;
                }
                assert_eq!(
                    cache.borrow().order(&order_id).unwrap().status(),
                    OrderStatus::Emulated
                );
                assert!(posts.try_recv().is_err());

                let crossed = json!([quote(2.40, 5), quote(2.40, 5)]);
                sip.send(Message::text(crossed.to_string())).await.unwrap();
                let (body, response) = posts.recv().await.unwrap();
                assert_eq!(body["client_order_id"], "PAPER-STOP");
                assert_eq!(body["type"], "limit");
                assert_eq!(
                    body["time_in_force"],
                    time_in_force.to_string().to_lowercase()
                );
                assert_eq!(body["extended_hours"], true);
                assert!(body.get("stop_price").is_none());
                let event = json!({
                    "stream": "trade_updates",
                    "data": {"event": "new", "timestamp": now.to_rfc3339(), "order": response},
                });
                socket.send(Message::text(event.to_string())).await.unwrap();
                while !cache
                    .borrow()
                    .order(&order_id)
                    .is_some_and(|order| order.status() == OrderStatus::Accepted)
                {
                    tokio::task::yield_now().await;
                }
            } else {
                let cache = cache.borrow();
                let pending = cache.order(&order_id).unwrap();
                serialized_events = Some(serde_json::to_vec(&pending.events()).unwrap());
            }
            handle.stop();
            (sip, socket)
        };
        let (result, _sockets) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(node.run(), broker)
        })
        .await
        .expect("Emulated order failed to initialize or release");
        result.unwrap();
        assert!(posts.try_recv().is_err());
        node.dispose();
    }

    server.abort();
}

#[derive(Debug)]
struct ClosingStrategy {
    core: StrategyCore,
    position_id: PositionId,
    run_handle: Option<LiveNodeHandle>,
    observed: Rc<RefCell<Vec<Vec<TradeId>>>>,
}

impl ClosingStrategy {
    fn assert_recovered(&self) -> Vec<TradeId> {
        let cache = self.cache();
        let position = cache.position(&self.position_id).unwrap();
        let order = cache.order(&ClientOrderId::from("CLOSE")).unwrap();
        assert_eq!(order.status(), OrderStatus::Filled);
        assert_eq!(order.filled_qty(), Quantity::from(2));
        assert_eq!(position.closing_order_id, Some(order.client_order_id()));
        assert!(position.is_closed());
        assert_eq!(position.realized_pnl, Some(Money::from("4 USD")));
        assert_eq!(position.commissions(), vec![Money::zero(Currency::USD())]);
        assert!(
            self.portfolio()
                .net_position(&position.instrument_id)
                .is_zero()
        );
        let trades: Vec<_> = order.trade_ids().into_iter().copied().collect();
        assert_eq!(trades.len(), 2);
        assert_ne!(trades[0], trades[1]);
        assert_eq!(position.trade_ids.len(), 3); // One opening fill and both closing fills
        assert!(trades.iter().all(|id| position.trade_ids.contains(id)));
        trades
    }
}

impl DataActor for ClosingStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.observed.borrow_mut().push(self.assert_recovered());
        if let Some(handle) = &self.run_handle {
            handle.stop();
        }
        Ok(())
    }
}

nautilus_strategy!(ClosingStrategy);

pub(super) fn accepted_order(
    trader: TraderId,
    strategy: StrategyId,
    account: AccountId,
    instrument: InstrumentId,
    id: &str,
    side: OrderSide,
) -> OrderAny {
    let order = OrderTestBuilder::new(OrderType::Market)
        .trader_id(trader)
        .strategy_id(strategy)
        .instrument_id(instrument)
        .client_order_id(ClientOrderId::from(id))
        .side(side)
        .quantity(Quantity::from(2))
        .build();
    accept_order(order, account, id)
}

pub(super) fn accept_order(mut order: OrderAny, account: AccountId, venue_id: &str) -> OrderAny {
    order
        .apply(TestOrderEventStubs::submitted(&order, account))
        .unwrap();
    order
        .apply(TestOrderEventStubs::accepted(
            &order,
            account,
            VenueOrderId::from(venue_id),
        ))
        .unwrap();
    order
}

#[derive(Debug)]
struct AmendStrategy {
    core: StrategyCore,
    price: Option<Price>,
}

nautilus_strategy!(AmendStrategy);

impl DataActor for AmendStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.modify_order(
            "ORIGINAL".into(),
            Some(Quantity::from(2)),
            self.price,
            None,
            None,
            None,
        )
    }
}

#[rstest]
#[case::queued_market("AAPL", false, StatusCode::OK)]
#[case::queued_market_broker_rejects("AAPL", false, StatusCode::UNPROCESSABLE_ENTITY)]
#[case::extended_etf_gtc("QQQ", true, StatusCode::OK)]
#[case::stock_option("AAPL261218C00200000", false, StatusCode::OK)]
#[case::extended_etf_option("SPY261218C00600000", true, StatusCode::OK)]
#[case::index_option("SPXW261218C06000000", false, StatusCode::OK)]
#[case::lost_option_ack("SPXW261218C06000000", false, StatusCode::SERVICE_UNAVAILABLE)]
#[tokio::test]
async fn strategy_amends_a_working_order(
    #[case] symbol: &'static str,
    #[case] extended: bool,
    #[case] http_status: StatusCode,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let is_option = !matches!(symbol, "AAPL" | "QQQ");
    let is_limit = is_option || extended;
    let tif = if extended && !is_option {
        TimeInForce::Gtc
    } else {
        TimeInForce::Day
    };
    let (wire, mut patches) = mpsc::unbounded_channel();
    let reject = http_status == StatusCode::UNPROCESSABLE_ENTITY;
    let replacement = std::sync::Arc::new(std::sync::OnceLock::<Value>::new());
    let recorded = replacement.clone();
    let recent = replacement.clone();
    let exact = replacement.clone();
    let app = Router::new()
        .route("/v2/account", get(|| async {
            Json(json!({"account_number":"TEST","currency":"USD","cash":"1000000"}))
        }))
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities/FILL", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(async move || Json(recent.get().cloned().into_iter().collect::<Vec<_>>())))
        .route("/v2/orders/NEW", get(async move || Json(exact.get().unwrap().clone())))
        .route("/v2/orders/OLD", get(move || async move {
            let mut row = order("OLD", false);
            row["symbol"] = json!(symbol);
            if is_option { row["asset_class"] = json!("us_option"); }
            row["replaced_by"] = json!("NEW");
            Json(row)
        }).patch(async move |Json(body): Json<Value>| {
            if reject {
                wire.send(body).unwrap();
                let error = json!({"code":42_210_000, "message":"cannot replace order in accepted status"});
                return (http_status, Json(error));
            }
            let mut row = order("NEW", false);
            row["replaces"] = json!("OLD");
            row["client_order_id"] = body["client_order_id"].clone();
            row["qty"] = body["qty"].clone();
            row["symbol"] = json!(symbol);
            row["extended_hours"] = json!(extended);
            row["created_at"] = json!(get_atomic_clock_realtime().get_time_ns().to_rfc3339());
            row["submitted_at"] = row["created_at"].clone();
            if is_option { row["asset_class"] = json!("us_option"); }
            row["time_in_force"] = json!(tif.to_string().to_lowercase());
            if is_limit {
                row["type"] = json!("limit");
                row["limit_price"] = body["limit_price"].clone();
            }
            recorded.set(row.clone()).unwrap();
            wire.send(body).unwrap();
            if http_status == StatusCode::OK {
                (http_status, Json(row))
            } else {
                (http_status, Json(json!({"message":"upstream unavailable"})))
            }
        }));
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let account = config.account_id;
    let client = ClientId::from("ALPACA");
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .with_reconciliation(false)
    .add_exec_client(
        Some(client.to_string()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config),
    )
    .unwrap()
    .build()
    .unwrap();
    let cache = node.kernel().cache();
    let id = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    let instrument = if is_option {
        let mut option = nautilus_model::instruments::stubs::option_contract_appl();
        option.id = id;
        option.raw_symbol = id.symbol;
        if symbol.starts_with("SPX") {
            option.asset_class = nautilus_model::enums::AssetClass::Index;
        }
        InstrumentAny::OptionContract(option)
    } else {
        InstrumentAny::Equity(nautilus_model::instruments::Equity {
            id,
            ..equity_aapl()
        })
    };
    cache.borrow_mut().add_instrument(instrument).unwrap();
    if !is_limit {
        let now = get_atomic_clock_realtime().get_time_ns();
        cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                id,
                Price::from("199.99"),
                Price::from("200.00"),
                Quantity::from(100),
                Quantity::from(100),
                now,
                now,
            ))
            .unwrap();
    }
    let strategy = StrategyId::from("AMEND-001");
    let original_id = ClientOrderId::from("ORIGINAL");
    let mut builder = OrderTestBuilder::new(if is_limit {
        OrderType::Limit
    } else {
        OrderType::Market
    });
    builder
        .trader_id(node.kernel().trader_id())
        .strategy_id(strategy)
        .instrument_id(id)
        .client_order_id(original_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(3))
        .price(Price::from("1.00"))
        .time_in_force(tif);
    if extended {
        builder.tags(vec![ALPACA_EXTENDED_HOURS_TAG.into()]);
    }
    let original = accept_order(builder.build(), account, "OLD");
    cache
        .borrow_mut()
        .add_order(original, None, Some(client), false)
        .unwrap();
    node.add_strategy(AmendStrategy {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy),
            ..Default::default()
        }),
        price: is_limit.then(|| Price::from("1.25")),
    })
    .unwrap();
    let handle = node.handle();
    let broker = async {
        let mut socket = accept_private(&ws).await;
        let mut body = patches.recv().await.unwrap();
        let alias = body
            .as_object_mut()
            .unwrap()
            .remove("client_order_id")
            .unwrap();
        assert_ne!(alias, original_id.as_str());
        assert_eq!(
            body,
            if is_limit {
                json!({"qty":"2","limit_price":"1.25"})
            } else {
                json!({"qty":"2"})
            }
        );
        if http_status == StatusCode::SERVICE_UNAVAILABLE {
            drop(socket);
            socket = accept_private(&ws).await;
        }
        loop {
            let completed = cache.borrow().order(&original_id).is_some_and(|order| {
                let observed = order.events().iter().any(|event| {
                    if reject {
                        matches!(event, OrderEventAny::ModifyRejected(_))
                    } else {
                        matches!(event, OrderEventAny::Updated(_))
                    }
                });
                if observed {
                    assert_eq!(order.status(), OrderStatus::Accepted);
                    assert_eq!(order.time_in_force(), tif);
                    if is_limit && !reject {
                        assert_eq!(order.price(), Some(Price::from("1.25")));
                    }
                    assert_eq!(order.quantity(), Quantity::from(if reject { 3 } else { 2 }));
                    assert_eq!(
                        order.venue_order_id(),
                        Some(if reject { "OLD" } else { "NEW" }.into())
                    );
                }
                observed
            });
            if completed {
                break;
            }
            tokio::task::yield_now().await;
        }
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .expect("Expected the standard strategy modification to resolve");
    result.unwrap();
    assert!(patches.try_recv().is_err());
    node.dispose();
    server.abort();
}

#[rstest]
#[case::healthy_orders(false, &[], 1, true)]
#[case::orders_retry(false, &[StatusCode::SERVICE_UNAVAILABLE], 2, true)]
#[case::positions_retry(true, &[StatusCode::SERVICE_UNAVAILABLE], 2, true)]
#[case::persistent_failure(false, &[StatusCode::SERVICE_UNAVAILABLE; 2], 2, false)]
#[case::forbidden(false, &[StatusCode::FORBIDDEN], 1, false)]
#[tokio::test]
async fn startup_discovers_instruments_before_reconciling(
    #[case] positions_only: bool,
    #[case] discovery_failures: &'static [StatusCode],
    #[case] discovery_attempts: usize,
    #[case] should_start: bool,
) {
    const SYMBOL: &str = "SPY261218C00650000";
    let instrument = InstrumentId::from("SPY261218C00650000.ALPACA");
    let owner = StrategyId::from("CLAIM-001");
    let client_order_id = ClientOrderId::from("DISCOVERY-GTC");
    let venue_order_id = VenueOrderId::from("97bde636-20a8-4384-9946-b81f6410947e");
    let submitted = get_atomic_clock_realtime()
        .get_time_ns()
        .saturating_sub(DurationNanos::from_secs(600));
    let order = json!({
        "id":venue_order_id.as_str(), "client_order_id":client_order_id.as_str(), "symbol":SYMBOL,
        "asset_class":"us_option", "type":"limit", "side":"buy", "time_in_force":"gtc",
        "qty":"1", "limit_price":"1.00", "status":"new", "filled_qty":"0",
        "created_at":submitted.to_rfc3339()
    });
    let orders = Arc::new(AtomicUsize::new(0));
    let positions = Arc::new(AtomicUsize::new(0));
    let order_reads = Arc::clone(&orders);
    let position_reads = Arc::clone(&positions);
    let app = Router::new()
        .route("/v2/account", get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }))
        .route("/v2/account/activities/FILL", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(move |Query(query): Query<HashMap<String, String>>| {
            let order = order.clone();
            let orders = Arc::clone(&order_reads);
            async move {
                if query["status"] != "open" {
                    return Ok(Json(json!([])));
                }
                let attempt = orders.fetch_add(1, Ordering::SeqCst);
                if positions_only {
                    return Ok(Json(json!([])));
                }
                if let Some(status) = discovery_failures.get(attempt) {
                    return Err(*status);
                }
                Ok(Json(json!([order])))
            }
        }))
        .route("/v2/positions", get(move || {
            let attempt = position_reads.fetch_add(1, Ordering::SeqCst);
            async move {
                if !positions_only {
                    return Ok(Json(json!([])));
                }
                if let Some(status) = discovery_failures.get(attempt) {
                    return Err(*status);
                }
                Ok(Json(json!([{"symbol":SYMBOL,"asset_class":"us_option","qty":"1","side":"long","avg_entry_price":"1.05"}])))
            }
        }))
        .route("/v2/options/contracts/{symbol}", get(async || Json(json!({
            "symbol":SYMBOL, "root_symbol":"SPY", "underlying_symbol":"SPY", "expiration_date":"2026-12-18",
            "type":"call", "style":"american", "strike_price":"650", "size":"100", "multiplier":"100",
            "status":"active", "tradable":true,
            "deliverables":[{"type":"equity","symbol":"SPY","amount":"100","allocation_percentage":"100","settlement_method":"DTC","delayed_settlement":false}]
        }))));
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture".into())
        .api_secret("fixture".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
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
    node.register_external_order_claims(owner, &[instrument])
        .unwrap();
    let cache = node.kernel().cache();
    assert!(cache.borrow().instrument(&instrument).is_none());
    let handle = node.handle();
    let broker = async {
        let socket = accept_private(&ws).await;
        if should_start {
            while !handle.is_running() {
                tokio::task::yield_now().await;
            }
            let cache = cache.borrow();
            assert!(cache.instrument(&instrument).is_some());
            if positions_only {
                assert_eq!(
                    cache
                        .positions_open(Some(&ALPACA_VENUE), Some(&instrument), None, None, None)
                        .len(),
                    1
                );
            } else {
                let working = cache.order(&client_order_id).unwrap();
                assert_eq!(working.venue_order_id(), Some(venue_order_id));
                assert_eq!(working.strategy_id(), owner);
                assert_eq!(working.status(), OrderStatus::Accepted);
            }
            handle.stop();
        }
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    if should_start {
        result.unwrap();
    } else {
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains(venue_order_id.as_str()), "{error}");
        assert!(error.contains(&instrument.to_string()), "{error}");
        assert!(cache.borrow().instrument(&instrument).is_none());
    }
    assert_eq!(
        orders.load(Ordering::SeqCst),
        if positions_only {
            2
        } else {
            discovery_attempts + 1
        }
    );
    assert_eq!(
        positions.load(Ordering::SeqCst),
        if positions_only {
            discovery_attempts + 1
        } else {
            2
        }
    );
    node.dispose();
    server.abort();
}

#[tokio::test]
async fn startup_requires_the_definition_of_an_external_order_placed_after_discovery() {
    let (data_tx, mut data) = mpsc::unbounded_channel();
    set_data_event_sender(data_tx);
    let orders = Arc::new(OnceLock::new());
    let listed = orders.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route(
            "/v2/orders",
            get(async move || Json(listed.get().cloned().into_iter().collect::<Vec<_>>())),
        )
        .route(
            "/v2/assets/SPY",
            get(|| async {
                Json(json!({"symbol":"SPY","class":"us_equity","exchange":"NYSE",
                    "status":"active","tradable":true,"fractionable":true}))
            }),
        )
        .fallback(|| async { Json(json!([])) });
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, mut socket, mut events, server) =
        super::connect_with_listener(app, cache.clone(), super::CancellationToken::new(), &ws)
            .await;
    client.start().unwrap();
    let venue = VenueOrderId::from("LATE-SPY");
    let instrument = InstrumentId::from("SPY.ALPACA");
    orders.set(order(venue.as_str(), false)).unwrap();
    stream_update(&mut socket, venue.as_str(), false).await;
    let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap();
    assert!(
        matches!(event, Some(ExecutionEvent::Report(ExecutionReport::Order(report)))
        if report.venue_order_id == venue)
    );

    let error = client
        .generate_startup_mass_status(Some(5), &[])
        .await
        .unwrap_err();
    assert!(error.to_string().contains(venue.as_str()), "{error}");
    assert!(
        error.to_string().contains(&instrument.to_string()),
        "{error}"
    );
    assert!(data.try_recv().is_err());

    // A new connection discovers the order. Apply its definition as the node would.
    client.disconnect().await.unwrap();
    let (connected, _socket) = tokio::join!(client.connect(), accept_private(&ws));
    connected.unwrap();
    let Ok(super::DataEvent::Data(Data::Instrument(definition))) = data.try_recv() else {
        panic!("Expected the SPY definition on reconnect");
    };
    cache.borrow_mut().add_instrument(*definition).unwrap();
    let mass = client
        .generate_startup_mass_status(Some(5), &[])
        .await
        .unwrap()
        .unwrap();
    assert!(mass.reports_complete());
    assert_eq!(mass.order_reports()[&venue].instrument_id, instrument);
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::full_account(false, false)]
#[case::scoped(true, false)]
#[case::fills_ahead_of_order(false, true)]
#[tokio::test]
async fn offline_close_replays_once_before_strategy_starts(
    #[case] scoped: bool,
    #[case] stale: bool,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let now = get_atomic_clock_realtime().get_time_ns();
    let before = |seconds: u64| UnixNanos::from(now.as_u64() - seconds * 1_000_000_000);
    let ts = |seconds| before(seconds).to_rfc3339();
    let mut closing = json!({
        "id":"CLOSE","client_order_id":"CLOSE","symbol":"AAPL","asset_class":"us_equity",
        "type":"market","side":"sell","time_in_force":"day","status":"filled","qty":"2",
        "filled_qty":"2","filled_avg_price":"102","created_at":ts(40),"filled_at":ts(10)
    });

    if stale {
        closing["status"] = json!("new");
        closing["filled_qty"] = json!("0");
        closing["filled_avg_price"] = Value::Null;
        closing["filled_at"] = Value::Null;
    }
    let mut fills = json!([
        {"id":"a","order_id":"CLOSE","symbol":"AAPL","side":"sell","qty":"1","cum_qty":"1","price":"101","transaction_time":ts(20)},
        {"id":"b","order_id":"CLOSE","symbol":"AAPL","side":"sell","qty":"1","cum_qty":"2","price":"103","transaction_time":ts(10)}
    ]);

    if scoped {
        fills.as_array_mut().unwrap().push(json!({
            "id":"c","order_id":"OTHER","symbol":"MSFT","side":"buy","qty":"1",
            "cum_qty":"1","price":"200","transaction_time":ts(5),
        }));
    }
    let app = Router::new()
        .route(
            "/v2/orders/OTHER",
            get(|| async { StatusCode::SERVICE_UNAVAILABLE }),
        )
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10004"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let rows = if q["status"] == "open" && !stale {
                    json!([])
                } else {
                    json!([closing])
                };
                async move { Json(rows) }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move || {
                let rows = fills.clone();
                async move { Json(rows) }
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let strategy = StrategyId::from("RECOVERY-001");
    let client = ClientId::from("ALPACA");
    let instrument_id = InstrumentId::from("AAPL.ALPACA");
    let instrument = InstrumentAny::Equity(nautilus_model::instruments::Equity {
        id: instrument_id,
        ..equity_aapl()
    });
    let position_id = PositionId::new(format!("{instrument_id}-{strategy}"));
    let observed = Rc::new(RefCell::new(Vec::new()));
    let mut restored = None;
    let mut restored_account = None;
    for replay in [false, true] {
        let mut cfg = LiveNodeConfig {
            delay_post_stop: Duration::ZERO,
            ..Default::default()
        };

        if scoped {
            cfg.exec_engine.reconciliation_instrument_ids = Some(vec![instrument_id.to_string()]);
        }
        let mut node = LiveNodeBuilder::from_config(cfg)
            .unwrap()
            .with_reconciliation_lookback_mins(5)
            .add_exec_client(
                Some(client.to_string()),
                Box::new(AlpacaExecutionClientFactory),
                Box::new(config.clone()),
            )
            .unwrap()
            .build()
            .unwrap();
        let trader = node.kernel().trader_id();
        let cache = node.kernel().cache();
        {
            let mut cache = cache.borrow_mut();
            cache.add_instrument(instrument.clone()).unwrap();
            if let Some(account) = restored_account.take() {
                cache.add_account(account).unwrap();
            }
            let (orders, position) = restored.take().unwrap_or_else(|| {
                let mut opening = accepted_order(
                    trader,
                    strategy,
                    config.account_id,
                    instrument_id,
                    "OPEN",
                    OrderSide::Buy,
                );
                let close = accepted_order(
                    trader,
                    strategy,
                    config.account_id,
                    instrument_id,
                    "CLOSE",
                    OrderSide::Sell,
                );
                let fill = TestOrderEventStubs::filled(
                    &opening,
                    &instrument,
                    Some(TradeId::from("opening")),
                    Some(position_id),
                    Some(Price::from("100.00")),
                    Some(Quantity::from(2)),
                    None,
                    Some(Money::zero(Currency::USD())),
                    Some(before(600)),
                    Some(config.account_id),
                );
                opening.apply(fill.clone()).unwrap();
                (
                    vec![(opening, Some(position_id)), (close, None)],
                    Position::new(&instrument, fill.into()),
                )
            });
            for (order, link) in orders {
                cache.add_order(order, link, Some(client), false).unwrap();
            }
            cache.add_position(&position, OmsType::Netting).unwrap();
        }
        node.add_strategy(ClosingStrategy {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(strategy),
                oms_type: Some(OmsType::Netting),
                ..Default::default()
            }),
            position_id,
            run_handle: (!replay).then(|| node.handle()),
            observed: observed.clone(),
        })
        .unwrap();
        let (result, socket) = tokio::time::timeout(Duration::from_secs(12), async {
            let lifecycle = async {
                if replay {
                    node.start().await?;
                    node.stop().await
                } else {
                    node.run().await
                }
            };
            tokio::join!(lifecycle, accept_private(&ws))
        })
        .await
        .unwrap();
        result.unwrap();
        {
            let cache = cache.borrow();
            let orders = cache
                .orders(None, None, None, None, None)
                .into_iter()
                .map(|o| (o.clone(), cache.position_id(&o.client_order_id()).copied()))
                .collect();
            restored = Some((orders, cache.position_owned(&position_id).unwrap()));
            restored_account = Some(cache.account_owned(&config.account_id).unwrap());
        }
        node.dispose();
        drop(socket);
    }
    server.abort();
    let rounds = observed.borrow();
    assert_eq!(rounds.len(), 2);
    assert_eq!(rounds[0], rounds[1]);
}

#[tokio::test]
async fn cached_terminal_fill_is_deduplicated_on_a_fresh_connection() {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(|| async { Json(json!([])) }));
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let (exec_tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(exec_tx);
    let (data_tx, _data) = mpsc::unbounded_channel();
    set_data_event_sender(data_tx);

    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let account_id = config.account_id;
    let instrument_id = InstrumentId::from("SPY.ALPACA");
    let instrument = InstrumentAny::Equity(nautilus_model::instruments::Equity {
        id: instrument_id,
        ..equity_aapl()
    });
    let mut order = OrderTestBuilder::new(OrderType::Market)
        .trader_id(trader)
        .instrument_id(instrument_id)
        .client_order_id(ClientOrderId::from("RESTORED-CLIENT"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .build();
    order
        .apply(TestOrderEventStubs::accepted(
            &order,
            account_id,
            VenueOrderId::from("RESTORED-VENUE"),
        ))
        .unwrap();
    let digest = blake3::hash(b"RESTORED-VENUE:1").to_hex();
    let fill = TestOrderEventStubs::filled(
        &order,
        &instrument,
        Some(TradeId::from(&digest.as_str()[..32])),
        None,
        Some(Price::from("650.00")),
        Some(Quantity::from(1)),
        None,
        Some(Money::zero(Currency::USD())),
        None,
        Some(account_id),
    );
    order.apply(fill).unwrap();
    assert!(order.is_closed());

    let cache = Rc::new(RefCell::new(Cache::default()));
    cache.borrow_mut().add_instrument(instrument).unwrap();
    cache
        .borrow_mut()
        .add_order(order, None, Some(client_id), false)
        .unwrap();
    let core = ExecutionClientCore::new(
        trader,
        client_id,
        *ALPACA_VENUE,
        OmsType::Netting,
        account_id,
        AccountType::Margin,
        None,
        cache.clone(),
    );
    let mut client = AlpacaExecutionClient::new(core, &config).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        let (connected, mut socket, _) = tokio::join!(
            client.connect(),
            accept_private(&ws),
            super::register_account(&cache, &mut events)
        );
        connected.unwrap();
        stream_update(&mut socket, "RESTORED-VENUE", true).await;
        stream_update(&mut socket, "BARRIER", false).await;
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Report(ExecutionReport::Order(report)))
            if report.venue_order_id.as_str() == "BARRIER"
        ));
        client.disconnect().await.unwrap();
    })
    .await
    .expect("Expected the replay to be suppressed before the next stream update");
    server.abort();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExitRecovery {
    Startup,
    Reconnect,
    CanceledDuringDisconnect,
}

#[rstest]
#[tokio::test]
async fn reconnect_books_a_partial_child_fill_once_across_rest_and_stream(
    #[values(
        ExitRecovery::Startup,
        ExitRecovery::Reconnect,
        ExitRecovery::CanceledDuringDisconnect
    )]
    recovery: ExitRecovery,
) {
    use nautilus_common::testing::wait_until_async;

    let startup = recovery == ExitRecovery::Startup;
    let cancel_first = recovery == ExitRecovery::CanceledDuringDisconnect;
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let now = || get_atomic_clock_realtime().get_time_ns().to_rfc3339();
    let partial = json!({
        "id":"EXIT-VENUE","client_order_id":"BROKER-EXIT","order_class":"oto","symbol":"AAPL",
        "asset_class":"us_equity","type":"limit","side":"sell","time_in_force":"day",
        "qty":"2","limit_price":"105","status":"partially_filled","filled_qty":"1",
        "filled_avg_price":"105","created_at":now()
    });
    let mut canceled = partial.clone();
    canceled["status"] = json!("canceled");
    let child_row = if cancel_first {
        canceled.clone()
    } else {
        partial.clone()
    };
    let (fill_requests, mut attempts) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/account", get(|| async {
            Json(json!({"account_number":"001","currency":"USD","cash":"10000"}))
        }))
        .route("/v2/positions", get(move || async move { Json(json!([{
            "symbol":"AAPL","asset_class":"us_equity","qty":if startup {"1"} else {"2"},"side":"long","avg_entry_price":"100"
        }])) }))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/orders/EXIT-VENUE", get(move || {
            let row = child_row.clone();
            async move { Json(row) }
        }))
        .route("/v2/account/activities/FILL", get(async move |Query(q): Query<HashMap<String,String>>| {
            let (reply, received) = oneshot::channel();
            fill_requests.send((q.get("order_id").cloned(),reply)).unwrap();
            received.await.unwrap()
        }));
    let server = tokio::spawn(axum::serve(http, app).into_future());

    let client_id = ClientId::from("ALPACA");
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .with_reconciliation(startup)
    .add_exec_client(
        Some(client_id.to_string()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config.clone()),
    )
    .unwrap()
    .build()
    .unwrap();
    let cache = node.kernel().cache();
    let trader = node.kernel().trader_id();
    let account = config.account_id;
    let strategy = StrategyId::from("RECOVERY-001");
    let id = InstrumentId::from("AAPL.ALPACA");
    let instrument = InstrumentAny::Equity(nautilus_model::instruments::Equity {
        id,
        ..equity_aapl()
    });
    let position_id = PositionId::new(format!("{id}-{strategy}"));
    let entry = ClientOrderId::from("ENTRY");
    let exit = ClientOrderId::from("LOCAL-EXIT");
    let builder = |kind, side, client_order_id| {
        let mut b = OrderTestBuilder::new(kind);
        b.trader_id(trader)
            .strategy_id(strategy)
            .instrument_id(id)
            .client_order_id(client_order_id)
            .side(side)
            .order_list_id(OrderListId::from("OTO-1"))
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(2));
        b
    };
    let mut parent = accept_order(
        builder(OrderType::Market, OrderSide::Buy, entry)
            .linked_order_ids(vec![exit])
            .contingency_type(ContingencyType::Oto)
            .build(),
        account,
        "ENTRY-VENUE",
    );
    let child = accept_order(
        builder(OrderType::Limit, OrderSide::Sell, exit)
            .parent_order_id(entry)
            .price(Price::from("105"))
            .build(),
        account,
        "EXIT-VENUE",
    );
    let fill = TestOrderEventStubs::filled(
        &parent,
        &instrument,
        Some(TradeId::from("opening")),
        Some(position_id),
        Some(Price::from("100")),
        Some(Quantity::from(2)),
        None,
        Some(Money::zero(Currency::USD())),
        None,
        Some(account),
    );
    parent.apply(fill.clone()).unwrap();
    let position = Position::new(&instrument, fill.into());
    {
        let mut cache = cache.borrow_mut();
        cache.add_instrument(instrument).unwrap();
        cache
            .add_order(parent, Some(position_id), Some(client_id), false)
            .unwrap();
        cache
            .add_order(child, Some(position_id), Some(client_id), false)
            .unwrap();
        cache.add_position(&position, OmsType::Netting).unwrap();
    }

    let handle = node.handle();
    let broker = async {
        let mut socket = accept_private(&ws).await;

        if !startup {
            wait_until_async(|| async { handle.is_running() }, Duration::from_secs(5)).await;
            drop(socket);
            socket = accept_private(&ws).await;
        }
        let (target, initial) = attempts.recv().await.unwrap();
        assert!(target.is_none());
        let scoped = startup || cancel_first;
        if scoped {
            initial.send(Ok(Json(json!([])))).unwrap();
        } else {
            initial.send(Err(StatusCode::SERVICE_UNAVAILABLE)).unwrap();
        }
        let (target, retry) = attempts.recv().await.unwrap();
        assert_eq!(target.as_deref(), scoped.then_some("EXIT-VENUE"));
        assert_eq!(
            cache.borrow().order(&exit).unwrap().status(),
            OrderStatus::Accepted
        );
        let ts = now();
        retry
            .send(Ok(Json(
                json!([{"id":"a","order_id":"EXIT-VENUE","symbol":"AAPL","side":"sell",
            "qty":"1","cum_qty":"1","price":"105","transaction_time":ts}]),
            )))
            .unwrap();

        let expected = if cancel_first {
            OrderStatus::Canceled
        } else {
            OrderStatus::PartiallyFilled
        };
        wait_until_async(
            || async {
                handle.is_running() && cache.borrow().order(&exit).unwrap().status() == expected
            },
            Duration::from_secs(5),
        )
        .await;

        if !startup {
            let replay = json!({"stream":"trade_updates","data":{
                "event":"partial_fill","timestamp":ts,"qty":"1","price":"105","order":partial
            }});
            socket
                .send(Message::text(replay.to_string()))
                .await
                .unwrap();
        }
        let cancel = json!({"stream":"trade_updates","data":{
            "event":"canceled","timestamp":now(),"order":canceled
        }});
        socket
            .send(Message::text(cancel.to_string()))
            .await
            .unwrap();
        wait_until_async(
            || async { cache.borrow().order(&exit).unwrap().status() == OrderStatus::Canceled },
            Duration::from_secs(5),
        )
        .await;
        assert!(
            attempts.try_recv().is_err(),
            "A booked execution triggered another read"
        );
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .expect("Partial child fill was not recovered and canceled");
    result.unwrap();
    {
        let cache = cache.borrow();
        let order = cache.order(&exit).unwrap();
        let position = cache.position(&position_id).unwrap();
        assert_eq!(order.filled_qty(), Quantity::from(1));
        assert_eq!(order.trade_ids().len(), 1);
        assert!(matches!(
            order.events_ref(),
            [.., OrderEventAny::Filled(_), OrderEventAny::Canceled(_)]
        ));
        assert_eq!(position.quantity, Quantity::from(1));
        assert_eq!(position.trade_ids.len(), 2);
        assert_eq!(position.realized_pnl, Some(Money::from("5 USD")));
    }
    node.dispose();
    server.abort();
}

#[tokio::test]
async fn configured_fee_sync_publishes_upserts_and_empty_polls_on_the_node_bus() {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let start = get_atomic_clock_realtime().get_time_ns();
    let app = Router::new()
        .route("/v2/account", get(|| async {
            Json(json!({"id":"broker-account","currency":"USD","cash":"10000"}))
        }))
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities/FILL", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities/FEE", get(move || async move {
            Json(json!([{"id":"fee-1","net_amount":"-0.17","currency":"USD","created_at": start.to_rfc3339()}]))
        }));
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .fee_sync(AlpacaFeeSyncSettings {
            start: UnixNanos::from(start.as_u64() - 1_000_000_000),
            interval: Duration::from_millis(50),
        })
        .build();
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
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
    .build()
    .unwrap();

    let updates = Rc::new(RefCell::new(Vec::new()));
    let received = Rc::clone(&updates);
    let handle = node.handle();
    let handler = ShareableMessageHandler::from_typed(move |custom: &CustomData| {
        let update = custom
            .data
            .as_any()
            .downcast_ref::<AlpacaFeeSyncUpdate>()
            .unwrap();
        // Subscribers can also decode the registered type from its serialized envelope.
        let bytes = serde_json::to_vec(&Data::Custom(custom.clone())).unwrap();
        let decoded: Data = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, Data::Custom(custom.clone()));
        let mut received = received.borrow_mut();
        received.push(update.clone());
        if received.len() >= 2 && handle.is_running() {
            handle.stop();
        }
    });
    let topic = "data.AlpacaFeeSyncUpdate".into();
    msgbus::subscribe_any(topic, handler.clone(), None);
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(node.run(), accept_private(&ws))
    })
    .await
    .unwrap();
    result.unwrap();
    msgbus::unsubscribe_any(topic, &handler);
    node.dispose();
    server.abort();

    let updates = updates.borrow();
    let first = &updates[0];
    assert_eq!(first.environment, AlpacaEnvironment::Paper);
    assert_eq!(first.broker_account_id, "broker-account");
    assert_eq!(first.fees.len(), 1);
    assert_eq!(first.fees[0].id, "fee-1");
    assert_eq!(first.fees[0].net_amount.to_string(), "-0.17");
    assert!(updates[1..].iter().all(|update| update.fees.is_empty()));
    assert!(
        updates
            .windows(2)
            .all(|pair| pair[0].through < pair[1].through)
    );
}

#[rstest]
#[case::unclaimed(true, false, "B")]
#[case::claimed(true, true, "B")]
#[case::prior_outside_window(false, true, "B")]
#[case::two_confirmations(true, true, "C")]
#[tokio::test]
async fn startup_stream_confirmation_completes_queued_replacement(
    #[case] include_original: bool,
    #[case] claimed: bool,
    #[case] expected: &str,
) {
    let mut original = order("A", false);
    original["status"] = json!("replaced");
    original["replaced_by"] = json!("B");
    let mut queued = order("B", false);
    queued["replaces"] = json!("A");
    queued["status"] = json!("pending_new");
    let (requests, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(async || Json(json!({"currency":"USD","cash":"10000"}))),
        )
        .route(
            "/v2/orders",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if q["status"] == "open" {
                    return Json(vec![queued]);
                }
                let (release, wait) = oneshot::channel();
                requests.send(release).unwrap();
                wait.await.unwrap();
                Json(if include_original {
                    vec![original, queued]
                } else {
                    vec![queued]
                })
            }),
        )
        .fallback(|| async { Json(json!([])) });
    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut spy = equity_aapl();
    spy.id = "SPY.ALPACA".into();
    if claimed {
        cache
            .borrow_mut()
            .set_external_order_claims("OWNER-001".into(), &[spy.id])
            .unwrap();
    }
    cache.borrow_mut().add_instrument(spy.into()).unwrap();
    let (mut client, mut socket, mut events, server) =
        super::connect(app, cache, super::CancellationToken::new()).await;
    client.start().unwrap();
    let confirm = async {
        let release = reads.recv().await.unwrap();
        for (prior, id) in [("A", "B"), ("B", "C")] {
            let mut next = order(id, false);
            next["replaces"] = json!(prior);
            super::cancels::update(&mut socket, "new", &next).await;
            let Some(ExecutionEvent::Report(ExecutionReport::Order(report))) = events.recv().await
            else {
                panic!("Expected the replacement confirmation");
            };
            assert_eq!(report.venue_order_id, VenueOrderId::from(id));
            if id == expected {
                break;
            }
        }
        release.send(()).unwrap();
    };
    let (mass, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(client.generate_startup_mass_status(Some(5), &[]), confirm)
    })
    .await
    .unwrap();
    let mass = mass.unwrap().unwrap();
    assert_eq!(
        mass.order_reports()[&VenueOrderId::from(expected)].order_status,
        OrderStatus::Accepted
    );
    assert_eq!(
        mass.order_reports()
            .values()
            .filter(|r| !r.order_status.is_closed())
            .count(),
        1
    );
    assert!(mass.reports_complete());
    client.disconnect().await.unwrap();
    server.abort();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkingOrderImport {
    Startup,
    ConfirmedReplacement,
    Replacing,
    ReplacingWithFill,
    PendingCancel,
    PendingCancelWithFill,
}

#[rstest]
#[case::accepted_current_replacement(
    "AAPL",
    "us_equity",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Accepted,
    &[],
    true,
    WorkingOrderImport::ConfirmedReplacement
)]
#[case::rejected_current_replacement(
    "AAPL",
    "us_equity",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Rejected,
    &[],
    true,
    WorkingOrderImport::ConfirmedReplacement
)]
#[case::replacing_option("SPY261218C00650000", "us_option", StrategyId::from("CLAIM-001"), OrderStatus::Expired, &[], true, WorkingOrderImport::Replacing)]
#[case::replacing_partial("AAPL", "us_equity", StrategyId::from("CLAIM-001"), OrderStatus::Canceled, &[], true, WorkingOrderImport::ReplacingWithFill)]
#[case::replacing_stock("AAPL", "us_equity", StrategyId::from("CLAIM-001"), OrderStatus::Canceled, &[], true, WorkingOrderImport::Replacing)]
#[case::external_stock("AAPL", "us_equity", StrategyId::external(), OrderStatus::Canceled, &[], true, WorkingOrderImport::Startup)]
#[case::claimed_option(
    "SPY261218C00650000",
    "us_option",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Expired,
    &[],
    true,
    WorkingOrderImport::Startup
)]
#[case::claimed_option_transient_definition_failure(
    "SPY261218C00650000",
    "us_option",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Expired,
    &[StatusCode::SERVICE_UNAVAILABLE],
    true,
    WorkingOrderImport::Startup
)]
#[case::claimed_option_persistent_definition_failure(
    "SPY261218C00650000",
    "us_option",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Expired,
    &[StatusCode::SERVICE_UNAVAILABLE; 2],
    false,
    WorkingOrderImport::Startup
)]
#[case::claimed_option_unknown_definition(
    "SPY261218C00650000",
    "us_option",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Expired,
    &[StatusCode::NOT_FOUND],
    false,
    WorkingOrderImport::Startup
)]
#[case::unclaimed_option_unknown_definition(
    "SPY261218C00650000",
    "us_option",
    StrategyId::external(),
    OrderStatus::Expired,
    &[StatusCode::NOT_FOUND],
    false,
    WorkingOrderImport::Startup
)]
#[case::external_stock_pending_cancel(
    "AAPL",
    "us_equity",
    StrategyId::external(),
    OrderStatus::Canceled,
    &[],
    true,
    WorkingOrderImport::PendingCancel
)]
#[case::claimed_option_pending_cancel_with_fill(
    "SPY261218C00650000",
    "us_option",
    StrategyId::from("CLAIM-001"),
    OrderStatus::Canceled,
    &[],
    true,
    WorkingOrderImport::PendingCancelWithFill
)]
#[tokio::test]
async fn reconnect_recovers_imported_working_order(
    #[case] symbol: &'static str,
    #[case] asset_class: &'static str,
    #[case] owner: StrategyId,
    #[case] expected_status: OrderStatus,
    #[case] definition_failures: &'static [StatusCode],
    #[case] should_recover: bool,
    #[case] import: WorkingOrderImport,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture".into())
        .api_secret("fixture".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let account = config.account_id;
    let generation = Arc::new(AtomicUsize::new(0));
    let account_generation = Arc::clone(&generation);
    let list_generation = Arc::clone(&generation);
    let definition_reads = Arc::new(AtomicUsize::new(0));
    let reads = Arc::clone(&definition_reads);
    let (probes, mut probed) = mpsc::unbounded_channel();
    let id = ClientOrderId::from("MANUAL-GTC");
    let uuid = VenueOrderId::from("97bde636-20a8-4384-9946-b81f6410947e");
    let submitted = get_atomic_clock_realtime()
        .get_time_ns()
        .saturating_sub(DurationNanos::from_secs(600));
    let from_stream = matches!(
        import,
        WorkingOrderImport::PendingCancel | WorkingOrderImport::PendingCancelWithFill
    );
    let startup_fill = import == WorkingOrderImport::ReplacingWithFill;
    let with_fill = startup_fill || import == WorkingOrderImport::PendingCancelWithFill;
    let filled_qty = Quantity::from(u32::from(with_fill));
    let row = json!({
        "id":uuid.as_str(), "client_order_id":id.as_str(), "symbol":symbol,
        "asset_class":asset_class, "type":"limit",
        "replaces": (import == WorkingOrderImport::ConfirmedReplacement).then_some("previous"),
        "side":"buy", "time_in_force":"gtc", "qty":if with_fill { "2" } else { "1" }, "limit_price":"1.00",
        "status":"new", "filled_qty":"0", "created_at":submitted.to_rfc3339()
    });
    let mut working = row.clone();
    if import == WorkingOrderImport::Replacing || startup_fill {
        working["status"] = json!("pending_replace");
        working["replaced_by"] = json!("candidate");
        if startup_fill {
            working["filled_qty"] = json!("1");
            working["filled_avg_price"] = json!("1.00");
        }
    }
    let stream_order = row.clone();
    let app = Router::new()
        .route("/v2/account", get(move || {
            let cash = 10_000 + account_generation.load(Ordering::SeqCst);
            async move { Json(json!({"account_number":"001","currency":"USD","cash":cash.to_string()})) }
        }))
        .route("/v2/positions", get(async move || Json(if startup_fill {
            json!([{"symbol":symbol,"asset_class":asset_class,"side":"long","qty":"1","avg_entry_price":"1.00"}])
        } else {json!([])})))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities/FILL", get(move |Query(q): Query<HashMap<String, String>>| async move {
            if startup_fill && q.contains_key("order_id") {
                assert_eq!(q["order_id"], uuid.as_str());
                return Json(json!([{"id":"early","order_id":uuid.as_str(),"symbol":symbol,"side":"buy",
                    "qty":"1","cum_qty":"1","price":"1.00","transaction_time":submitted.to_rfc3339()}]));
            }
            assert!(q.contains_key("after"));
            Json(json!([]))
        }))
        .route("/v2/assets/AAPL", get(|| async { Json(json!({
            "symbol":"AAPL","class":"us_equity","exchange":"NASDAQ","status":"active","tradable":true,"fractionable":true
        })) }))
        .route("/v2/options/contracts/{symbol}", get(move || {
            let index = reads.fetch_add(1, Ordering::SeqCst);
            async move {
                if let Some(status) = definition_failures.get(index) {
                    return Err(*status);
                }
                Ok(Json(json!({
                    "symbol":symbol, "root_symbol":"SPY", "underlying_symbol":"SPY",
                    "expiration_date":"2026-12-18", "type":"call", "style":"american", "strike_price":"650",
                    "size":"100","multiplier":"100","status":"active","tradable":true,
                    "deliverables":[{"type":"equity","symbol":"SPY","amount":"100","allocation_percentage":"100","settlement_method":"DTC","delayed_settlement":false}]
                })))
            }
        }))
        .route("/v2/orders", get(move |Query(q): Query<HashMap<String, String>>| {
            let rows = match q["status"].as_str() {
                "open" if !from_stream && list_generation.load(Ordering::SeqCst) == 0 => json!([working]),
                "open" => json!([]),
                "all" if q.contains_key("after") => json!([]),
                _ => panic!("Unexpected unbounded order history query: {q:?}"),
            };
            async move { Json(rows) }
        }))
        .route("/v2/orders/{uuid}", get(async move |Path(target): Path<String>| {
            let mut row = row;
            if target == "previous" {
                row["id"] = json!(target);
                row["client_order_id"] = json!("original");
                row["limit_price"] = json!("0.99");
                row["created_at"] = json!((submitted - DurationNanos::from_secs(60)).to_rfc3339());
                row["status"] = json!("replaced");
                row["replaces"] = Value::Null;
                row["replaced_by"] = json!(uuid.as_str());
                return Json(row);
            }

            probes.send(target).unwrap();
            row["status"] = json!(expected_status.to_string().to_lowercase());
            row["updated_at"] = json!(get_atomic_clock_realtime().get_time_ns().to_rfc3339());
            if with_fill {
                row["filled_qty"] = json!("1");
                row["filled_avg_price"] = json!("1.00");
            }
            Json(row)
        }));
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
    let instrument = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    if !owner.is_external() {
        node.register_external_order_claims(owner, &[instrument])
            .unwrap();
    }
    let handle = node.handle();
    let cache = node.kernel().cache();
    if from_stream {
        let definition = if asset_class == "us_option" {
            let mut option = nautilus_model::instruments::stubs::option_contract_appl();
            option.id = instrument;
            option.raw_symbol = instrument.symbol;
            InstrumentAny::OptionContract(option)
        } else {
            InstrumentAny::Equity(nautilus_model::instruments::Equity {
                id: instrument,
                ..equity_aapl()
            })
        };
        cache.borrow_mut().add_instrument(definition).unwrap();
    }
    assert!(cache.borrow().order(&id).is_none());
    let broker = async {
        let mut socket = accept_private(&ws).await;
        if !should_recover {
            return socket;
        }
        while !handle.is_running() {
            tokio::task::yield_now().await;
        }
        if from_stream {
            assert!(cache.borrow().order(&id).is_none());
            let timestamp = get_atomic_clock_realtime().get_time_ns().to_rfc3339();
            let mut order = stream_order;
            order["status"] = json!("pending_cancel");
            order["updated_at"] = json!(timestamp);
            let pending = json!({"stream":"trade_updates","data":{
                "event":"pending_cancel", "timestamp":timestamp, "order":order
            }});
            socket
                .send(Message::text(pending.to_string()))
                .await
                .unwrap();
            socket
                .send(Message::text(pending.to_string()))
                .await
                .unwrap();
            if with_fill {
                order["status"] = json!("partially_filled");
                order["filled_qty"] = json!("1");
                let fill = json!({"stream":"trade_updates","data":{
                    "event":"partial_fill", "timestamp":timestamp, "order":order,
                    "qty":"1", "price":"1.00"
                }});
                socket.send(Message::text(fill.to_string())).await.unwrap();
                socket.send(Message::text(fill.to_string())).await.unwrap();
            }
        }
        let working_status = if with_fill {
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::Accepted
        };
        while !cache
            .borrow()
            .order(&id)
            .is_some_and(|order| order.status() == working_status)
        {
            tokio::task::yield_now().await;
        }
        {
            let cache = cache.borrow();
            let order = cache.order(&id).unwrap();
            assert_eq!(order.account_id(), Some(account));
            assert_eq!(order.strategy_id(), owner);
            assert_eq!(order.venue_order_id(), Some(uuid));
            if import == WorkingOrderImport::ConfirmedReplacement {
                assert_eq!(
                    order.venue_order_ids(),
                    vec![&VenueOrderId::from("previous"), &uuid]
                );
            }
            assert_eq!(order.filled_qty(), filled_qty);
            assert_eq!(
                order
                    .events()
                    .iter()
                    .filter(|event| matches!(event, OrderEventAny::Accepted(_)))
                    .count(),
                1
            );
        }
        assert!(probed.try_recv().is_err());
        for round in 1..=2 {
            generation.store(round, Ordering::SeqCst);
            drop(socket);
            socket = accept_private(&ws).await;
            // The reconnect publishes this account balance after applying its order reports.
            let cash = Money::from_decimal(Decimal::from(10_000 + round), Currency::USD()).unwrap();
            while cache
                .borrow()
                .account(&account)
                .and_then(|a| a.balance_total(Some(Currency::USD())))
                != Some(cash)
            {
                tokio::task::yield_now().await;
            }
            let cache = cache.borrow();
            let order = cache.order(&id).unwrap();
            assert_eq!(order.status(), expected_status);
            assert_eq!(order.venue_order_id(), Some(uuid));
            assert_eq!(order.strategy_id(), owner);
            assert_eq!(order.trade_ids().len(), usize::from(with_fill));
            assert_eq!(order.filled_qty(), filled_qty);
            if round == 1 || !expected_status.is_closed() {
                assert_eq!(probed.try_recv().unwrap(), uuid.as_str());
            }
            assert!(probed.try_recv().is_err());
        }
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    if should_recover {
        result.unwrap();
    } else {
        let message = format!("{:#}", result.unwrap_err());
        assert!(message.contains(uuid.as_str()), "{message}");
        assert!(message.contains(&instrument.to_string()), "{message}");
        assert!(cache.borrow().order(&id).is_none());
        assert!(probed.try_recv().is_err());
    }
    if asset_class == "us_option" && !from_stream {
        assert_eq!(
            definition_reads.load(Ordering::SeqCst),
            definition_failures.len() + usize::from(should_recover)
        );
    }
    node.dispose();
    server.abort();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FillTiming {
    BeforeRead,
    AfterRead,
    DuringRead,
    ReplayDuringRead,
    StaleOrder,
    StalePosition,
    BothReads,
}

#[rstest]
#[case::position_ahead(0, 1, true, None, FillTiming::DuringRead)]
#[case::position_behind(0, 1, true, Some(5), FillTiming::StalePosition)]
#[case::second_execution(1, 2, true, Some(5), FillTiming::DuringRead)]
#[case::external(1, 2, false, None, FillTiming::DuringRead)]
#[case::stream_only(0, 1, false, Some(5), FillTiming::DuringRead)]
#[case::already_in_history(1, 1, true, Some(5), FillTiming::DuringRead)]
#[case::overlapping_backfill(2, 2, true, Some(5), FillTiming::DuringRead)]
#[case::queued_before_startup(0, 1, true, None, FillTiming::BeforeRead)]
#[case::late_history_replay(1, 1, true, Some(5), FillTiming::AfterRead)]
#[case::late_partial_fill(0, 1, true, None, FillTiming::AfterRead)]
#[case::late_full_fill(0, 2, true, Some(5), FillTiming::AfterRead)]
#[case::late_second_fill(1, 2, true, Some(5), FillTiming::AfterRead)]
#[case::unstable_snapshot(0, 2, true, None, FillTiming::BothReads)]
#[tokio::test]
async fn startup_counts_stream_executions_once(
    #[case] history: u8,
    #[case] total: u8,
    #[case] cached: bool,
    #[case] lookback: Option<u64>,
    #[case] timing: FillTiming,
) {
    let mut instrument = equity_aapl();
    instrument.id = "AAPL.ALPACA".into();
    let harness = ExecutionHarness::new(
        TraderId::from("TEST-001"),
        ClientId::from("ALPACA"),
        AccountId::from("ALPACA-001"),
        instrument.into(),
    );
    let cache = harness.cache();
    if cached {
        let order = accepted_order(
            harness.trader_id(),
            StrategyId::from("TEST-001"),
            harness.account_id(),
            harness.instrument_id(),
            "RESTORED",
            OrderSide::Buy,
        );
        cache
            .borrow_mut()
            .add_order(order, None, Some(harness.client_id()), false)
            .unwrap();
    }

    let now = get_atomic_clock_realtime().get_time_ns();
    let time = move |n: u8| (now - DurationNanos::from_secs(4 - u64::from(n))).to_rfc3339();
    let row = |n: u8| {
        json!({
            "id":"RESTORED", "client_order_id":"RESTORED", "symbol":"AAPL", "asset_class":"us_equity",
            "type":"market", "side":"buy", "time_in_force":"day", "qty":"2", "filled_qty":n.to_string(),
            "status": (["new", "partially_filled", "filled"][usize::from(n)]),
            "filled_avg_price":(n > 0).then_some("100.00"),
            "created_at":time(0), "submitted_at":time(0), "updated_at":time(n)
        })
    };
    let orders = if !cached && history == 0 {
        json!([])
    } else {
        json!([row(history)])
    };
    // A late stream replay can already be in the activities response
    let activities = if timing == FillTiming::AfterRead {
        total
    } else {
        history.min(1)
    };
    let fills = (1..=activities)
        .map(|n| {
            json!({
                "id":n.to_string(),"order_id":"RESTORED","symbol":"AAPL","side":"buy",
                "qty":"1","cum_qty":n.to_string(),"price":"100.00","transaction_time":time(n)
            })
        })
        .collect::<Vec<_>>();
    let (gate, mut reads) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
    let count = Arc::new(AtomicUsize::new(0));
    let position_reads = count.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(move || {
                let v = orders.clone();
                async move { Json(v) }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let mut v = fills.clone();

                if q.contains_key("order_id") {
                    assert_eq!(history, 2);
                    assert_eq!(q["order_id"], "RESTORED");
                    v.push(json!({
                        "id":"second","order_id":"RESTORED","symbol":"AAPL","side":"buy",
                        "qty":"1","cum_qty":"2","price":"100.00","transaction_time":time(2)
                    }));
                }
                async move { Json(v) }
            }),
        )
        .route(
            "/v2/positions",
            get(move || {
                let gate = gate.clone();
                let read = position_reads.fetch_add(1, Ordering::Relaxed);
                async move {
                    // The first request discovers instruments. Hold the next one until dispatch.
                    if read == 0 {
                        return Json(json!([]));
                    }
                    if !matches!(timing, FillTiming::BeforeRead | FillTiming::AfterRead)
                        && (read == 1 || (read == 2 && timing == FillTiming::BothReads))
                    {
                        let (release, wait) = oneshot::channel();
                        gate.send(release).unwrap();
                        wait.await.unwrap();
                    }
                    if read == 1 && timing == FillTiming::StalePosition {
                        return Json(json!([]));
                    }
                    Json(json!([{
                        "symbol":"AAPL","asset_class":"us_equity","qty":total.to_string(),
                        "side":"long","avg_entry_price":"100.00"
                    }]))
                }
            }),
        );
    let (client, mut socket, mut events, server) =
        super::connect(app, cache.clone(), super::CancellationToken::new()).await;

    let update = |n| {
        Message::text(
            json!({"stream":"trade_updates","data":{
                "event":if n == 2 {"fill"} else {"partial_fill"},
                "order":row(n),"timestamp":time(n),"qty":"1","price":"100.00"
            }})
            .to_string(),
        )
    };
    let (mass, queued) = tokio::time::timeout(Duration::from_secs(5), async {
        let mut send = async |n| {
            socket.send(update(n)).await.unwrap();
            events.recv().await.unwrap()
        };
        let read = client.generate_mass_status(lookback);
        match timing {
            FillTiming::BeforeRead => {
                let queued = send(total).await;
                (read.await, queued)
            }
            FillTiming::AfterRead => (read.await, send(total).await),
            _ => tokio::join!(read, async {
                if timing == FillTiming::BothReads {
                    let release = reads.recv().await.unwrap();
                    send(1).await;
                    release.send(()).unwrap();
                }
                let release = reads.recv().await.unwrap();
                let queued = send(total).await;
                release.send(()).unwrap();
                queued
            }),
        }
    })
    .await
    .unwrap();
    let refresh =
        !matches!(timing, FillTiming::BeforeRead | FillTiming::AfterRead) && history < total;
    assert_eq!(count.load(Ordering::Relaxed), 2 + usize::from(refresh));
    if timing == FillTiming::BothReads {
        assert!(
            mass.unwrap_err()
                .to_string()
                .contains("both startup position reads")
        );
        server.abort();
        return;
    }
    let mass = mass.unwrap().unwrap();
    assert_eq!(mass.reports_complete(), lookback.is_some());
    let report = &mass.order_reports()[&VenueOrderId::from("RESTORED")];
    assert_eq!(report.filled_qty, Quantity::from(i64::from(total)));
    assert_eq!(
        report.order_status,
        if total == 2 {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        }
    );
    assert_eq!(report.ts_last.to_rfc3339(), time(total));
    if timing != FillTiming::BeforeRead && cached {
        assert!(matches!(
            queued,
            ExecutionEvent::Report(ExecutionReport::Fill(_))
        ));
    }
    harness.register_client(Box::new(client)).unwrap();
    let mut manager = ExecutionManager::new(
        harness.clock().clone(),
        cache.clone(),
        ExecutionManagerConfig::default(),
    )
    .unwrap();
    let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
    assert!(
        !result
            .events
            .iter()
            .any(|event| matches!(event, OrderEventAny::FillVoided(_)))
    );
    assert!(
        result.unresolved_positions.is_empty(),
        "{:?}",
        result.unresolved_positions
    );
    // The position must already come from the real trades before the node drains its queue.
    let order_id = ClientOrderId::from("RESTORED");
    assert_eq!(
        cache.borrow().order(&order_id).unwrap().trade_ids().len(),
        usize::from(total)
    );
    AsyncRunner::handle_exec_event(queued);
    let cache = cache.borrow();
    let positions = cache.positions_open(None, None, None, None, None);
    assert_eq!(positions.len(), 1);
    if cached {
        assert_eq!(positions[0].strategy_id, StrategyId::from("TEST-001"));
    }
    assert_eq!(positions[0].quantity, Quantity::from(i64::from(total)));
    assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
    let order = cache.order(&order_id).unwrap();
    assert_eq!(order.filled_qty(), positions[0].quantity);
    assert_eq!(order.trade_ids().len(), usize::from(total));
    assert!(
        order
            .trade_ids()
            .iter()
            .all(|id| positions[0].trade_ids.contains(id))
    );
    assert_eq!(
        mass.fill_reports()[&VenueOrderId::from("RESTORED")].len(),
        usize::from(total)
    );
    server.abort();
}

#[rstest]
#[case::selected_before_read("AAPL", "MSFT", 2)]
#[case::selected_during_positions("MSFT", "AAPL", 3)]
#[tokio::test]
async fn startup_scope_keeps_stream_delivery_separate_from_fill_recovery(
    #[case] before: &str,
    #[case] during: &str,
    #[case] expected_reads: usize,
) {
    let (data_tx, _data_rx) = mpsc::unbounded_channel();
    set_data_event_sender(data_tx);
    let (requests, mut queries) = mpsc::unbounded_channel();
    let (gate, mut reads) = mpsc::unbounded_channel();
    let count = Arc::new(AtomicUsize::new(0));
    let position_reads = count.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let rows = if let Some(id) = q.get("order_id") {
                    requests.send(id.clone()).unwrap();
                    json!([{
                        "id":"old", "order_id":id, "symbol":id, "side":"buy", "qty":"1",
                        "cum_qty":"1", "price":"100", "transaction_time":"2020-01-02T15:30:00Z",
                    }])
                } else {
                    json!([])
                };
                async move { Json(rows) }
            }),
        )
        .route(
            "/v2/positions",
            get(move || {
                let gate = gate.clone();
                let read = position_reads.fetch_add(1, Ordering::Relaxed);
                async move {
                    // Discovery precedes the first startup position read
                    if read == 0 {
                        return Json(json!([]));
                    }

                    if read == 1 {
                        let (release, wait) = oneshot::channel();
                        gate.send(release).unwrap();
                        wait.await.unwrap();
                    }
                    Json(json!([{
                        "symbol":"AAPL", "asset_class":"us_equity", "qty":"2",
                        "side":"long", "avg_entry_price":"100.50",
                    }]))
                }
            }),
        );
    let (mut client, mut socket, mut events, server) =
        super::connect(app, Rc::default(), super::CancellationToken::new()).await;
    let selected = InstrumentId::from("AAPL.ALPACA");
    let mut send = async |symbol: &str| {
        let mut row = order(symbol, true);
        row["symbol"] = json!(symbol);
        row["created_at"] = json!("2020-01-02T15:29:00Z");
        row["qty"] = json!("2");
        row["filled_qty"] = json!("2");
        row["filled_avg_price"] = json!("100.50");
        let ts = get_atomic_clock_realtime().get_time_ns().to_rfc3339();
        let msg = json!({"stream":"trade_updates","data":{
            "event":"fill", "order":row, "timestamp":ts, "qty":"1", "price":"101"
        }});
        socket.send(Message::text(msg.to_string())).await.unwrap();
        let event = events.recv().await.unwrap();
        assert!(matches!(event,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills))
                if report.instrument_id.symbol.as_str() == symbol && fills.len() == 1
        ));
    };
    let mass = tokio::time::timeout(Duration::from_secs(5), async {
        send(before).await;
        let scope = [selected];
        let read = client.generate_startup_mass_status(Some(5), &scope);
        let (mass, ()) = tokio::join!(read, async {
            let release = reads.recv().await.unwrap();
            send(during).await;
            release.send(()).unwrap();
        });
        mass.unwrap().unwrap()
    })
    .await
    .unwrap();
    assert_eq!(count.load(Ordering::Relaxed), expected_reads);
    assert_eq!(queries.try_recv().unwrap(), "AAPL");
    assert!(queries.try_recv().is_err());
    assert!(mass.reports_complete());
    assert_eq!(mass.order_reports().len(), 1);
    assert_eq!(mass.fill_reports().len(), 1);
    assert_eq!(mass.fill_reports()[&VenueOrderId::from("AAPL")].len(), 2);
    assert_eq!(mass.position_reports().len(), 1);
    assert_eq!(
        mass.position_reports()[&selected][0].quantity,
        Quantity::from(2)
    );
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::rest(FillTiming::AfterRead, false, true)]
#[case::stale_gtc(FillTiming::StaleOrder, true, true)]
#[case::queued(FillTiming::BeforeRead, true, true)]
#[case::during_positions(FillTiming::DuringRead, false, true)]
#[case::claimed_during_positions(FillTiming::DuringRead, true, true)]
#[case::queued_history_unavailable(FillTiming::BeforeRead, false, false)]
#[case::late_history_unavailable(FillTiming::DuringRead, true, false)]
#[case::overlapping_replay(FillTiming::ReplayDuringRead, false, false)]
#[tokio::test]
async fn startup_recovers_old_external_order_filled_during_read(
    #[case] timing: FillTiming,
    #[case] claimed: bool,
    #[case] history_available: bool,
) {
    let mut instrument = equity_aapl();
    instrument.id = "AAPL.ALPACA".into();
    let harness = ExecutionHarness::new(
        TraderId::from("TEST-001"),
        ClientId::from("ALPACA"),
        AccountId::from("ALPACA-001"),
        instrument.into(),
    );
    let cache = harness.cache();
    let mut manager = ExecutionManager::new(
        harness.clock().clone(),
        cache.clone(),
        ExecutionManagerConfig::default(),
    )
    .unwrap();
    let strategy = if claimed {
        let strategy = StrategyId::from("TEST-001");
        manager
            .claim_external_orders(harness.instrument_id(), strategy)
            .unwrap();
        strategy
    } else {
        StrategyId::external()
    };

    let now = || get_atomic_clock_realtime().get_time_ns();
    let submitted = now() - DurationNanos::from_secs(7200);
    let first = submitted + DurationNanos::from_secs(3600);
    let filled_at = Arc::new(OnceLock::new());
    let stale = timing == FillTiming::StaleOrder;
    let in_rest = stale || matches!(timing, FillTiming::AfterRead | FillTiming::ReplayDuringRead);
    let during_read = matches!(
        timing,
        FillTiming::DuringRead | FillTiming::ReplayDuringRead
    );
    let row = move |ts: UnixNanos| {
        json!({
            "id":"VENUE", "client_order_id":"GTC", "symbol":"AAPL", "asset_class":"us_equity",
            "type":"limit", "limit_price":"105", "side":"buy", "time_in_force":"gtc",
            "qty":"100", "filled_qty":"100", "filled_avg_price":"102", "status":"filled",
            "created_at":submitted.to_rfc3339(), "updated_at":ts.to_rfc3339(),
            "filled_at":in_rest.then(|| ts.to_rfc3339())
        })
    };
    let (requests, mut queries) = mpsc::unbounded_channel();
    let (gate, mut reads) = mpsc::unbounded_channel();
    let count = Arc::new(AtomicUsize::new(0));
    let position_reads = count.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route("/v2/orders", get(move |Query(q): Query<HashMap<String, String>>| async move {
            if stale && q["status"] == "open" {
                let mut order = row(first);
                order["status"] = json!("partially_filled");
                order["filled_qty"] = json!("60");
                order["filled_avg_price"] = json!("100");
                order["filled_at"] = Value::Null;
                return Json(json!([order]));
            }
            Json(json!([]))
        }))
        .route(
            "/v2/orders/VENUE",
            get(move |State(ts): State<Arc<OnceLock<UnixNanos>>>| async move {
                Json(row(*ts.get().unwrap()))
            }),
        )
        .route("/v2/account/activities/FILL", get(move |State(ts): State<Arc<OnceLock<UnixNanos>>>,
            Query(query): Query<HashMap<String, String>>| {
            let scoped = query.contains_key("order_id");
            requests.send(query).unwrap();
            async move {
                if in_rest {
                    ts.get_or_init(now);
                }
                let Some(last) = ts.get() else { return Json(json!([])) };
                let activity = |qty, cum, price, at: UnixNanos| json!({
                    "id":format!("trade-{cum}"), "order_id":"VENUE", "symbol":"AAPL", "side":"buy",
                    "qty":qty, "cum_qty":cum, "price":price, "transaction_time":at.to_rfc3339()
                });
                let mut fills = vec![activity("40", "100", "105", *last)];
                if scoped && history_available {
                    fills.push(activity("60", "60", "100", first));
                }
                Json(json!(fills))
            }
        }))
        .route("/v2/positions", get(move |State(ts): State<Arc<OnceLock<UnixNanos>>>| {
            let read = position_reads.fetch_add(1, Ordering::Relaxed);
            let gate = gate.clone();
            async move {
                let filled = ts.get().is_some();
                if read == 1 && during_read {
                    let (release, wait) = oneshot::channel();
                    gate.send(release).unwrap();
                    wait.await.unwrap();
                }
                Json(json!([{
                    "symbol":"AAPL", "asset_class":"us_equity", "side":"long",
                    "qty":if filled {"100"} else {"60"},
                    "avg_entry_price":if filled {"102"} else {"100"}
                }]))
            }
        }))
        .with_state(filled_at.clone());
    let (client, mut socket, mut events, server) =
        super::connect(app, cache.clone(), super::CancellationToken::new()).await;
    harness.register_client(Box::new(client)).unwrap();

    let send = async {
        let ts = *filled_at.get_or_init(now);
        socket.send(Message::text(json!({"stream":"trade_updates","data":{
            "event":"fill", "order":row(ts), "timestamp":ts.to_rfc3339(), "qty":"40", "price":"105"
        }}).to_string())).await.unwrap();
        events.recv().await.unwrap()
    };
    let (mass, queued) = tokio::time::timeout(Duration::from_secs(5), async {
        let read = working_order_snapshot(&harness);
        match timing {
            FillTiming::BeforeRead => {
                let queued = send.await;
                (read.await, queued)
            }
            FillTiming::AfterRead | FillTiming::StaleOrder => (read.await, send.await),
            _ => tokio::join!(read, async {
                let release = reads.recv().await.unwrap();
                let queued = send.await;
                release.send(()).unwrap();
                queued
            }),
        }
    })
    .await
    .unwrap();

    assert_eq!(mass.reports_complete(), history_available);
    assert_eq!(
        count.load(Ordering::Relaxed),
        2 + usize::from(timing == FillTiming::DuringRead)
    );
    let venue = VenueOrderId::from("VENUE");
    let report = &mass.order_reports()[&venue];
    assert_eq!(report.order_status, OrderStatus::Filled);
    assert_eq!(report.filled_qty, Quantity::from(100));
    if stale {
        assert_eq!(report.ts_last, *filled_at.get().unwrap());
        assert!(report.avg_px.is_none());
    }
    let fills = &mass.fill_reports()[&venue];
    assert!(matches!(
        &queued,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, trades))
            if order.venue_order_id == venue && trades.len() == 1
                && trades[0].trade_id == fills.last().unwrap().trade_id
    ));
    assert!(queries.try_recv().unwrap().contains_key("after"));
    let scoped = queries.try_recv().unwrap();
    assert_eq!(scoped["order_id"], "VENUE");
    assert!(!scoped.contains_key("after"));
    assert!(queries.try_recv().is_err());
    if !history_available {
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].last_qty, Quantity::from(40));
        assert_eq!(
            mass.order_reports()[&venue].order_status,
            OrderStatus::Filled
        );
        server.abort();
        return;
    }
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].ts_event, first);
    assert_eq!(fills[1].ts_event, *filled_at.get().unwrap());
    for (fill, qty, price, cumulative) in [(&fills[0], 60, "100", 60), (&fills[1], 40, "105", 100)]
    {
        let digest = blake3::hash(format!("VENUE:{cumulative}").as_bytes()).to_hex();
        assert_eq!(fill.trade_id.as_str(), &digest.as_str()[..32]);
        assert_eq!(fill.last_qty, Quantity::from(qty));
        assert_eq!(fill.last_px, Price::from(price));
    }
    let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
    assert!(result.unresolved_positions.is_empty());
    AsyncRunner::handle_exec_event(queued);

    let replay = working_order_snapshot(&harness).await;
    assert!(replay.reports_complete());
    assert!(replay.fill_reports().is_empty());
    assert!(queries.try_recv().unwrap().contains_key("after"));
    assert!(queries.try_recv().is_err());
    let cache = cache.borrow();
    assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
    let order = cache.order_ref(&ClientOrderId::from("GTC")).unwrap();
    assert_eq!(order.strategy_id(), strategy);
    assert_eq!(order.status(), OrderStatus::Filled);
    assert_eq!(order.filled_qty(), Quantity::from(100));
    assert_eq!(order.avg_px(), Some(Decimal::from(102)));
    assert_eq!(order.trade_ids().len(), 2);
    let positions = cache.positions_open(None, None, None, None, None);
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity, order.filled_qty());
    assert_eq!(positions[0].avg_px_open, Decimal::from(102));
    assert!(
        fills
            .iter()
            .all(|fill| positions[0].trade_ids.contains(&fill.trade_id))
    );
    server.abort();
}

#[rstest]
#[case::cached_equity(false, OrderSide::Buy)]
#[case::claimed_option(true, OrderSide::Sell)]
#[tokio::test]
async fn startup_recovers_only_missing_working_order_fills(
    #[case] option: bool,
    #[case] side: OrderSide,
    #[values(false, true)] replaced: bool,
    #[values(false, true)] stale: bool,
) {
    let (symbol, class, instrument) = if option {
        let mut option = nautilus_model::instruments::stubs::option_contract_appl();
        option.id = "AAPL261218C00200000.ALPACA".into();
        option.raw_symbol = option.id.symbol;
        (
            "AAPL261218C00200000",
            "us_option",
            InstrumentAny::OptionContract(option),
        )
    } else {
        let mut equity = equity_aapl();
        equity.id = "AAPL.ALPACA".into();
        ("AAPL", "us_equity", InstrumentAny::Equity(equity))
    };
    let harness = ExecutionHarness::new(
        TraderId::from("TEST-001"),
        ClientId::from("ALPACA"),
        AccountId::from("ALPACA-001"),
        instrument,
    );
    let cache = harness.cache();
    let strategy = StrategyId::from("TEST-001");
    let id = ClientOrderId::from("GTC");
    let venue = VenueOrderId::from("VENUE");
    let first = if replaced { "BEFORE" } else { "VENUE" };
    let mut manager = ExecutionManager::new(
        harness.clock().clone(),
        cache.clone(),
        ExecutionManagerConfig::default(),
    )
    .unwrap();

    if option {
        manager
            .claim_external_orders(harness.instrument_id(), strategy)
            .unwrap();
    } else {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(harness.trader_id())
            .strategy_id(strategy)
            .instrument_id(harness.instrument_id())
            .client_order_id(id)
            .side(side)
            .time_in_force(TimeInForce::Gtc)
            .price(Price::from("12"))
            .quantity(Quantity::from(5))
            .build();
        let order = accept_order(order, harness.account_id(), first);
        cache
            .borrow_mut()
            .add_order(order, None, Some(harness.client_id()), false)
            .unwrap();
    }

    let now = get_atomic_clock_realtime().get_time_ns();
    let time = move |mins| (now - DurationNanos::try_from_mins(mins).unwrap()).to_rfc3339();
    let direction = if option { "sell" } else { "buy" };
    let total = Arc::new(AtomicUsize::new(1));
    let current = move |n: usize| {
        json!({
            "id": "VENUE", "client_order_id": if replaced && !option {"AMEND"} else {"GTC"},
            "symbol": symbol, "asset_class": class, "type": "limit", "side": direction,
            "time_in_force": "gtc", "qty": "5", "limit_price": if option {"9"} else {"12"},
            "status": "partially_filled", "filled_qty": if stale {"1".to_owned()} else {n.to_string()},
            "created_at": time(if replaced {7} else {10}), "updated_at": time(1),
            "replaces": replaced.then_some("BEFORE"),
        })
    };
    let (tx, mut requests) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"account_number":"001","currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(
                move |State(total): State<Arc<AtomicUsize>>,
                      Query(q): Query<HashMap<String, String>>| async move {
                    if q["status"] == "open" {
                        Json(json!([current(total.load(Ordering::SeqCst))]))
                    } else {
                        Json(json!([]))
                    }
                },
            ),
        )
        .route(
            "/v2/orders/VENUE",
            get(move |State(total): State<Arc<AtomicUsize>>| async move {
                Json(current(total.load(Ordering::SeqCst)))
            }),
        )
        .route(
            "/v2/orders/BEFORE",
            get(move || async move {
                Json(json!({
                    "id": "BEFORE", "client_order_id": if option {"ORIGINAL"} else {"GTC"},
                    "symbol": symbol, "asset_class": class, "type": "limit", "side": direction,
                    "time_in_force": "gtc", "qty": "5", "limit_price": if option {"9"} else {"12"},
                    "status": "replaced", "filled_qty": "1", "created_at": time(10),
                    "updated_at": time(7), "replaced_by": "VENUE",
                }))
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(
                move |State(total): State<Arc<AtomicUsize>>,
                      Query(q): Query<HashMap<String, String>>| {
                    let scoped = q.get("order_id").cloned();
                    tx.send(q).unwrap();
                    async move {
                        // Only the third execution lies inside the five-minute window
                        let uuid = |i| if i == 1 { first } else { "VENUE" };
                        let fills = (1..=total.load(Ordering::SeqCst))
                        .rev()
                        .filter(|i| scoped.as_ref().map_or(*i == 3, |id| id == uuid(*i)))
                        .map(|i| json!({
                            "id": format!("activity-{i}"), "order_id": uuid(i), "symbol": symbol,
                            "side": direction, "qty": "1", "cum_qty": i.to_string(),
                            "price": (9 + i).to_string(), "transaction_time": time([0, 8, 6, 1][i]),
                        }))
                        .collect::<Vec<_>>();
                        Json(fills)
                    }
                },
            ),
        )
        .route(
            "/v2/positions",
            get(move |State(total): State<Arc<AtomicUsize>>| async move {
                let n = total.load(Ordering::SeqCst);
                Json(json!([{
                    "symbol": symbol, "asset_class": class,
                    "qty": if option {format!("-{n}")} else {n.to_string()},
                    "side": if option {"short"} else {"long"},
                    "avg_entry_price": if n == 1 {"10"} else {"11"},
                }]))
            }),
        )
        .with_state(total.clone());
    let (client, _socket, mut events, server) =
        super::connect(app, cache.clone(), super::CancellationToken::new()).await;
    harness.register_client(Box::new(client)).unwrap();

    for (n, expected_prices) in [(1, &[10][..]), (3, &[11, 12][..]), (3, &[][..])] {
        total.store(n, Ordering::SeqCst);

        let mass = working_order_snapshot(&harness).await;
        assert!(mass.reports_complete());
        assert_eq!(
            mass.order_reports()[&venue].filled_qty,
            Quantity::from(n as i64)
        );
        let window = requests.try_recv().unwrap();
        assert!(window.contains_key("after") && !window.contains_key("order_id"));

        let expected_uuid = if n == 1 { first } else { "VENUE" };

        if !expected_prices.is_empty() {
            let scoped = requests.try_recv().unwrap();
            assert_eq!(scoped["order_id"], expected_uuid);
            assert!(!scoped.contains_key("after"));
        }
        assert!(requests.try_recv().is_err());
        let fills = mass.fill_reports();
        let reports = fills.values().flatten().collect::<Vec<_>>();
        assert_eq!(reports.len(), expected_prices.len());

        for (fill, price) in reports.iter().zip(expected_prices) {
            assert_eq!(fill.last_px.as_decimal(), Decimal::from(*price));
            assert_eq!(fill.last_qty, Quantity::from(1));
            assert_eq!(fill.order_side, side);
            assert_eq!(fill.client_order_id, Some(id));
            assert_eq!(fill.venue_order_id.as_str(), expected_uuid);
            let digest = blake3::hash(format!("{expected_uuid}:{}", price - 9).as_bytes()).to_hex();
            assert_eq!(fill.trade_id.as_str(), &digest.as_str()[..32]);
        }

        let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
        assert!(result.unresolved_positions.is_empty());
        assert!(
            !result
                .events
                .iter()
                .any(|event| matches!(event, OrderEventAny::FillVoided(_)))
        );

        while let Ok(event) = events.try_recv() {
            AsyncRunner::handle_exec_event(event);
        }
        let cache = cache.borrow();
        assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
        let order = cache.order_ref(&id).unwrap();
        assert_eq!(order.strategy_id(), strategy);
        assert_eq!(order.venue_order_id(), Some(venue));
        assert_eq!(order.status(), OrderStatus::PartiallyFilled);
        assert_eq!(order.filled_qty(), Quantity::from(n as i64));
        assert_eq!(order.trade_ids().len(), n);
        let positions = cache.positions_open(None, None, None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].quantity, order.filled_qty());
        assert_eq!(positions[0].is_short(), option);
        assert!(
            order
                .trade_ids()
                .iter()
                .all(|id| positions[0].trade_ids.contains(id))
        );
    }
    server.abort();
}

#[expect(
    clippy::await_holding_refcell_ref,
    reason = "only the mock venue runs while the harness collects the snapshot"
)]
async fn working_order_snapshot(harness: &ExecutionHarness) -> ExecutionMassStatus {
    harness
        .exec_engine()
        .borrow_mut()
        .generate_mass_status(&harness.client_id(), Some(5))
        .await
        .unwrap()
        .unwrap()
}

#[derive(Debug)]
struct RecoveredReplacement {
    core: StrategyCore,
    cached: bool,
    expected: OrderStatus,
    amend: bool,
    handle: LiveNodeHandle,
}

nautilus_strategy!(RecoveredReplacement, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        (!self.cached).then(|| vec!["AAPL.ALPACA".into()])
    }
});

impl RecoveredReplacement {
    fn assert_recovered(&self, client: ClientOrderId) {
        let cache = self.cache();
        let order = cache.order(&client).unwrap();
        assert_eq!(order.strategy_id(), StrategyId::from("RECOVERY-001"));
        assert_eq!(order.venue_order_id(), Some("C".into()));
        assert_eq!(order.price(), Some(Price::from("100")));
        assert_eq!(order.quantity(), Quantity::from(5));
        let ids: Vec<_> = order
            .venue_order_ids()
            .into_iter()
            .map(VenueOrderId::as_str)
            .collect();
        assert_eq!(ids, ["A", "B", "C"]);

        for id in ids {
            assert_eq!(cache.client_order_id(&id.into()), Some(client));
        }

        assert_eq!(order.status(), self.expected);
        if self.expected == OrderStatus::Accepted {
            assert!(order.filled_qty().is_zero());
        } else {
            assert_eq!(order.filled_qty(), Quantity::from(3));
            let mut executions: Vec<_> = order
                .events_ref()
                .iter()
                .filter_map(|event| {
                    let OrderEventAny::Filled(fill) = event else {
                        return None;
                    };
                    Some((fill.venue_order_id.as_str(), fill.last_px))
                })
                .collect();
            if self.expected.is_closed() {
                assert!(cache.orders_open(None, None, None, None, None).is_empty());
            } else {
                executions.sort_unstable();
            }
            assert_eq!(
                executions,
                [
                    ("A", Price::from("100")),
                    ("B", Price::from("99")),
                    ("C", Price::from("100"))
                ]
            );
        }
    }
}

impl DataActor for RecoveredReplacement {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let client = ClientOrderId::from(if self.cached { "ORIGINAL" } else { "alias-C" });

        self.assert_recovered(client);

        if self.expected.is_closed() {
            self.handle.stop();
            Ok(())
        } else if self.amend {
            self.modify_order(client, None, Some(Price::from("98")), None, None, None)
        } else {
            self.cancel_order(client, None, None)
        }
    }
}

#[rstest]
#[case::cached_cancel(true, OrderStatus::Accepted, false, None)]
#[case::cached_modify(true, OrderStatus::Accepted, true, None)]
#[case::cached_fills(true, OrderStatus::PartiallyFilled, false, None)]
#[case::claimed_cancel(false, OrderStatus::Accepted, false, None)]
#[case::claimed_fills(false, OrderStatus::PartiallyFilled, false, None)]
#[case::claimed_bracket_fills(false, OrderStatus::PartiallyFilled, false, Some("bracket"))]
#[case::claimed_oco_fills(false, OrderStatus::PartiallyFilled, false, Some("oco"))]
#[case::cached_canceled(true, OrderStatus::Canceled, false, None)]
#[case::cached_expired(true, OrderStatus::Expired, false, None)]
#[case::claimed_canceled(false, OrderStatus::Canceled, false, None)]
#[case::claimed_expired(false, OrderStatus::Expired, false, None)]
#[tokio::test]
async fn startup_restores_replacement_chain_before_strategy_start(
    #[case] cached: bool,
    #[case] expected: OrderStatus,
    #[case] amend: bool,
    #[case] order_class: Option<&'static str>,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let now = get_atomic_clock_realtime().get_time_ns();
    let time = move |mins| (now - DurationNanos::try_from_mins(mins).unwrap()).to_rfc3339();
    let filled = expected != OrderStatus::Accepted;
    let closed = expected.is_closed();
    let status = match expected {
        OrderStatus::Accepted => "new",
        OrderStatus::PartiallyFilled => "partially_filled",
        OrderStatus::Canceled => "canceled",
        OrderStatus::Expired => "expired",
        _ => unreachable!(),
    };
    let row = move |id: &str| {
        let (previous, next, n) = match id {
            "A" => (None, Some("B"), 1),
            "B" => (Some("A"), Some("C"), 2),
            "C" => (Some("B"), None, 3),
            _ => panic!("Unexpected order {id}"),
        };
        let age = if closed { 4 - n } else { 15 - 2 * n };
        // B's order row can lag both its last execution and C's confirmation.
        let (status, cumulative) = match (expected, id) {
            (OrderStatus::Canceled, "B") => ("pending_replace", 1),
            (_, "C") => (status, n),
            _ => ("replaced", n),
        };
        json!({
            "id": id, "client_order_id": if id == "A" { "ORIGINAL".to_owned() } else { format!("alias-{id}") },
            "symbol": "AAPL", "asset_class": "us_equity", "order_class": order_class,
            "type": "limit", "side": "buy",
            "time_in_force": "gtc", "qty": "5", "limit_price": if id == "B" {"99"} else {"100"},
            "status": status, "replaces": previous, "replaced_by": next,
            "filled_qty": if filled {cumulative} else {0}.to_string(),
            "created_at": time(age), "updated_at": time(age - 1),
        })
    };
    let (reads, mut lookups) = mpsc::unbounded_channel();
    let (wire, mut commands) = mpsc::unbounded_channel();
    let cancels = wire.clone();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number":"TEST","currency":"USD","cash":"10000"}))
            }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/positions",
            get(move || async move {
                Json(if filled {
                    json!([{
                        "symbol":"AAPL","asset_class":"us_equity","qty":"3","side":"long",
                        "avg_entry_price":"99.66666667"
                    }])
                } else {
                    json!([])
                })
            }),
        )
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                Json(match q["status"].as_str() {
                    "open" if !closed => json!([row("C")]),
                    "all" if closed => json!([row("C"), row("B"), row("A")]),
                    _ => json!([]),
                })
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(move |Path(id): Path<String>| async move {
                reads.send(id.clone()).unwrap();
                Json(row(&id))
            })
            .delete(move |Path(id): Path<String>| async move {
                cancels.send(("DELETE", id)).unwrap();
                StatusCode::NO_CONTENT
            })
            .patch(
                move |Path(id): Path<String>, Json(body): Json<Value>| async move {
                    wire.send(("PATCH", id)).unwrap();
                    let mut next = row("C");
                    next["id"] = json!("D");
                    next["replaces"] = json!("C");
                    next["client_order_id"] = body["client_order_id"].clone();
                    next["limit_price"] = body["limit_price"].clone();
                    Json(next)
                },
            ),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                let activity = |id: &str| {
                    let order = row(id);
                    let cumulative = match id {
                        "A" => "1",
                        "B" => "2",
                        "C" => "3",
                        _ => panic!("Unexpected fill lookup {id}"),
                    };
                    json!({
                        "id":id, "order_id":id,"symbol":"AAPL","side":"buy","qty":"1",
                        "cum_qty":cumulative,"price":order["limit_price"],
                        "transaction_time":order["updated_at"],
                    })
                };
                Json(match q.get("order_id") {
                    Some(id) => {
                        assert!(filled);
                        vec![activity(id)]
                    }
                    // The expired chain is missing only its middle execution.
                    None if expected == OrderStatus::Expired => vec![activity("C"), activity("A")],
                    None if closed => vec![activity("C"), activity("B"), activity("A")],
                    None => vec![],
                })
            }),
        );

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let client = ClientId::from("ALPACA");
    let strategy = StrategyId::from("RECOVERY-001");
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .with_reconciliation_lookback_mins(5)
    .add_exec_client(
        Some(client.to_string()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config.clone()),
    )
    .unwrap()
    .build()
    .unwrap();
    let cache = node.kernel().cache();
    let mut equity = equity_aapl();
    equity.id = "AAPL.ALPACA".into();
    let instrument = equity.id;
    cache.borrow_mut().add_instrument(equity.into()).unwrap();

    if cached {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(node.kernel().trader_id())
            .strategy_id(strategy)
            .instrument_id(instrument)
            .client_order_id("ORIGINAL".into())
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Gtc)
            .price(Price::from("100"))
            .quantity(Quantity::from(5))
            .build();
        cache
            .borrow_mut()
            .add_order(
                accept_order(order, config.account_id, "A"),
                None,
                Some(client),
                false,
            )
            .unwrap();
    }
    node.add_strategy(RecoveredReplacement {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy),
            oms_type: Some(OmsType::Netting),
            ..Default::default()
        }),
        cached,
        expected,
        amend,
        handle: node.handle(),
    })
    .unwrap();
    let handle = node.handle();
    let broker = async {
        let socket = accept_private(&ws).await;
        if closed {
            return socket;
        }
        let (method, target) = commands.recv().await.unwrap();
        assert_eq!(target, "C");
        assert_eq!(method, if amend { "PATCH" } else { "DELETE" });
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .unwrap();
    result.unwrap();
    if !closed {
        assert_eq!(lookups.try_recv().unwrap(), "B");
        assert_eq!(lookups.try_recv().unwrap(), "A");
    }
    assert!(lookups.try_recv().is_err());
    assert!(commands.try_recv().is_err());

    {
        let cache = cache.borrow();
        assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
        let positions = cache.positions_open(None, None, None, None, None);
        assert_eq!(positions.len(), usize::from(filled));

        if filled {
            assert_eq!(positions[0].quantity, Quantity::from(3));
            assert_eq!(positions[0].trade_ids.len(), 3);
        }
    }
    node.dispose();
    server.abort();
}
