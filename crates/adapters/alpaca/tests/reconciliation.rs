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

//! Verifies order and fill coverage during startup and periodic Alpaca reconciliation.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, Query},
    http::StatusCode,
    routing::get,
};
use nautilus_alpaca::{
    common::ALPACA_VENUE, config::AlpacaExecutionClientConfig, execution::AlpacaExecutionClient,
    factories::AlpacaExecutionClientFactory,
};
use nautilus_common::{
    cache::Cache,
    clients::{ExecutionClient, ExecutionReportTask},
    clock::VirtualClock,
    factories::ExecutionClientFactory,
    live::runner::set_exec_event_sender,
    messages::{
        ExecutionEvent, ExecutionReport,
        execution::{
            CancelOrder, GenerateFillReports, GenerateOrderStatusReport,
            GenerateOrderStatusReports, GeneratePositionStatusReports, QueryOrder,
        },
    },
};
use nautilus_core::UUID4;
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, AvgPxReconciliation, OmsType, OrderSide, OrderStatus, OrderType},
    events::{
        OrderEventAny,
        order::spec::{OrderFilledSpec, OrderUpdatedSpec},
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId,
        new_generic_spread_id,
    },
    instruments::{InstrumentAny, stubs::equity_aapl},
    orders::{Order, OrderAny, OrderTestBuilder, stubs::TestOrderEventStubs},
    position::Position,
    reports::{FillReport, OrderStatusReport},
    types::{Price, Quantity},
};
use rstest::rstest;
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{Notify, mpsc},
    time::timeout,
};
use url::Url;

async fn collect<T: 'static>(task: ExecutionReportTask<T>) -> anyhow::Result<T> {
    tokio::spawn(task.collection).await.unwrap();
    (task.finish)()
}

fn status_query(
    instrument: InstrumentId,
    client: ClientOrderId,
    venue: Option<VenueOrderId>,
) -> GenerateOrderStatusReport {
    GenerateOrderStatusReport::new(
        UUID4::new(),
        0.into(),
        Some(instrument),
        Some(client),
        venue,
        None,
        None,
    )
}

fn fill_query(
    instrument: Option<InstrumentId>,
    venue: Option<VenueOrderId>,
) -> GenerateFillReports {
    GenerateFillReports::new(
        UUID4::new(),
        0.into(),
        instrument,
        venue,
        None,
        None,
        None,
        None,
    )
}

fn assert_same_fills(mut actual: Vec<FillReport>, expected: &[FillReport]) {
    // Each query generates fresh report metadata for the same executions.
    for (report, reference) in actual.iter_mut().zip(expected) {
        report.report_id = reference.report_id;
        report.ts_init = reference.ts_init;
    }
    assert_eq!(actual, expected);
}

async fn targeted_report(
    client: &AlpacaExecutionClient,
    query: &GenerateOrderStatusReport,
    worker: bool,
) -> anyhow::Result<Option<OrderStatusReport>> {
    if worker {
        collect(client.generate_order_status_report_task(query).unwrap()).await
    } else {
        client.generate_order_status_report(query).await
    }
}

fn execution_client(origin: String) -> (AlpacaExecutionClient, Rc<RefCell<Cache>>) {
    let cache = Rc::new(RefCell::new(Cache::default()));
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(origin)
        .build();
    let core = ExecutionClientCore::new(
        TraderId::from("TEST-001"),
        ClientId::from("ALPACA"),
        *ALPACA_VENUE,
        OmsType::Netting,
        AccountId::from("ALPACA-001"),
        AccountType::Margin,
        None,
        cache.clone(),
    );
    (AlpacaExecutionClient::new(core, &config).unwrap(), cache)
}

#[tokio::test]
async fn startup_reports_preserve_the_configured_execution_client() {
    let app = Router::new()
        .route("/v2/orders", get(|| async { Json([order_row("working")]) }))
        .fallback(|| async { Json(json!([])) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let account = AccountId::from("ALPACA-042");
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
        .account_id(account)
        .build();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let client = AlpacaExecutionClientFactory
        .create(
            TraderId::from("TEST-001"),
            "ALPACA-EXEC",
            &config,
            Rc::new(RefCell::new(Cache::default())).into(),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .unwrap();
    let mass = client
        .generate_startup_mass_status(Some(5), &["SPY.ALPACA".into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.client_id(), ClientId::from("ALPACA-EXEC"));
    assert_eq!(client.account_id(), account);
    assert_eq!(client.venue(), *ALPACA_VENUE);
    assert_eq!(mass.client_id, client.client_id());
    assert_eq!(mass.account_id, account);
    assert_eq!(mass.venue, *ALPACA_VENUE);
    assert_eq!(
        mass.order_reports()[&VenueOrderId::from("working")].account_id,
        account
    );
    server.abort();
}

#[rstest]
#[case::activity_only(false)]
#[case::cached_order(true)]
#[tokio::test]
async fn startup_scope_limits_order_lookups_and_reports(#[case] cached: bool) {
    let (requests, mut lookups) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/orders",
            get(|| async {
                let mut replacement = order_row("amended");
                replacement["symbol"] = json!("MSFT");
                replacement["replaces"] = json!("previous");
                Json(json!([replacement]))
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(move |Path(id): Path<String>| {
                requests.send(id.clone()).unwrap();
                async move {
                    if id != "selected" {
                        return Err(StatusCode::SERVICE_UNAVAILABLE);
                    }
                    let mut order = order_row(&id);
                    order["symbol"] = json!("AAPL");
                    order["status"] = json!("filled");
                    order["filled_qty"] = json!("1");
                    Ok(Json(order))
                }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(|| async {
                let fills = [("selected", "AAPL"), ("excluded", "MSFT")].map(|(id, symbol)| {
                    json!({
                        "id":id, "order_id":id, "symbol":symbol, "side":"buy", "qty":"1",
                        "cum_qty":"1", "price":"100",
                        "transaction_time":jiff::Timestamp::now().to_string(),
                    })
                });
                Json(fills)
            }),
        )
        .route(
            "/v2/positions",
            get(|| async {
                Json(["AAPL", "MSFT"].map(|symbol| {
                    json!({
                        "symbol":symbol, "asset_class":"us_equity", "qty":"1", "side":"long",
                        "avg_entry_price":"100",
                    })
                }))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());

    if cached {
        bind_order(
            &client,
            &cache,
            "MSFT.ALPACA".into(),
            "excluded".into(),
            "LOCAL".into(),
        );
    }
    let aapl = InstrumentId::from("AAPL.ALPACA");
    let mass = client
        .generate_startup_mass_status(Some(5), &[aapl, "MSFT.OTHER".into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lookups.try_recv().unwrap(), "selected");
    assert!(lookups.try_recv().is_err());
    assert!(mass.reports_complete());
    assert_eq!(mass.order_reports().len(), 1);
    assert_eq!(mass.fill_reports().len(), 1);
    assert_eq!(mass.position_reports().len(), 1);
    let venue = VenueOrderId::from("selected");
    assert_eq!(mass.order_reports()[&venue].instrument_id, aapl);
    assert_eq!(mass.fill_reports()[&venue][0].instrument_id, aapl);
    assert_eq!(
        mass.position_reports()[&aapl][0].quantity,
        Quantity::from(1)
    );

    // An unrestricted read must still surface the failed order lookup
    assert!(client.generate_mass_status(Some(5)).await.is_err());
    assert!(std::iter::from_fn(|| lookups.try_recv().ok()).any(|id| id == "excluded"));
    let retry = client
        .generate_startup_mass_status(Some(5), &[aapl])
        .await
        .unwrap()
        .unwrap();
    assert!(retry.reports_complete());
    assert_eq!(
        retry.fill_reports()[&venue][0].trade_id,
        mass.fill_reports()[&venue][0].trade_id
    );
    server.abort();
}

#[tokio::test]
async fn startup_scope_without_alpaca_instruments_skips_account_reads() {
    let calls = Arc::new(AtomicUsize::new(0));
    let requests = calls.clone();
    let app = Router::new().fallback(move || async move {
        requests.fetch_add(1, Ordering::Relaxed);
        StatusCode::SERVICE_UNAVAILABLE
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let mass = client
        .generate_startup_mass_status(Some(5), &["AAPL.OTHER".into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(mass.client_id, client.client_id());
    assert_eq!(mass.account_id, client.account_id());
    assert_eq!(mass.venue, *ALPACA_VENUE);
    assert!(mass.lookback_start().is_some() && mass.reports_complete());
    assert!(mass.order_reports().is_empty());
    assert!(mass.fill_reports().is_empty());
    assert!(mass.position_reports().is_empty());
    server.abort();
}

#[rstest]
#[case::submitted("pending_new", None)]
#[case::pending_cancel("pending_cancel", Some(5))]
#[case::pending_replace("pending_replace", Some(5))]
#[tokio::test]
async fn startup_external_option_requires_an_in_scope_definition(
    #[case] status: &'static str,
    #[case] lookback: Option<u64>,
) {
    let mut row = order_row("manual");
    row["symbol"] = json!("SPY270319C00650000");
    row["asset_class"] = json!("us_option");
    row["status"] = json!(status);
    row["created_at"] = json!(jiff::Timestamp::now().to_string());
    let app = Router::new()
        .route("/v2/orders", get(async move || Json([row])))
        .fallback(|| async { Json(json!([])) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, _events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    client.start().unwrap();

    let excluded = client
        .generate_startup_mass_status(lookback, &["SPY.ALPACA".into()])
        .await
        .unwrap()
        .unwrap();
    assert!(excluded.order_reports().is_empty());
    assert_eq!(excluded.reports_complete(), lookback.is_some());

    let id = InstrumentId::from("SPY270319C00650000.ALPACA");
    let error = client
        .generate_startup_mass_status(lookback, &[id])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("manual"), "{error}");
    assert!(error.to_string().contains(&id.to_string()), "{error}");

    let direct = client
        .generate_mass_status(lookback)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(direct.order_reports().len(), 1);
    server.abort();
}

#[rstest]
#[case::canceled("canceled", Some(OrderStatus::Canceled))]
#[case::filled("filled", Some(OrderStatus::Filled))]
#[case::predecessor_fill_only("replaced", None)]
#[tokio::test]
async fn startup_history_without_a_definition_keeps_available_reports(
    #[case] status: &'static str,
    #[case] expected: Option<OrderStatus>,
) {
    let now = jiff::Timestamp::now();
    let has_fill = status != "canceled";
    let app = Router::new()
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                let mut row = order_row("old");
                row["created_at"] = json!(now.to_string());
                if status == "replaced" {
                    row["qty"] = json!("2");
                }
                // The recent list has advanced past the open-order read.
                if q["status"] == "all" {
                    row["status"] = json!(status);
                    row["filled_qty"] = json!(if has_fill { "1" } else { "0" });
                    if status == "replaced" {
                        row["replaced_by"] = json!("next");
                    }
                }
                let mut working = order_row("working");
                working["symbol"] = json!("AAPL");
                working["created_at"] = json!(now.to_string());
                Json([row, working])
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move || {
                Json(if has_fill {
                    json!([{"id":"trade","order_id":"old","symbol":"SPY","side":"buy","qty":"1",
                    "cum_qty":"1","price":"599.995","transaction_time":now.to_string()}])
                } else {
                    json!([])
                })
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, cache) =
        execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, _events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    client.start().unwrap();
    let mut equity = equity_aapl();
    equity.id = "AAPL.ALPACA".into();
    cache.borrow_mut().add_instrument(equity.into()).unwrap();

    let mass = client
        .generate_startup_mass_status(Some(5), &[])
        .await
        .unwrap()
        .unwrap();
    assert!(mass.lookback_start().is_some());
    assert!(!mass.reports_complete());
    let venue = VenueOrderId::from("old");
    let orders = mass.order_reports();
    let fills = mass.fill_reports();
    assert_eq!(orders.len(), 1 + usize::from(expected.is_some()));
    assert_eq!(orders.get(&venue).map(|order| order.order_status), expected);
    assert_eq!(
        orders[&VenueOrderId::from("working")].order_status,
        OrderStatus::Accepted
    );
    assert_eq!(fills.len(), usize::from(has_fill));
    if has_fill {
        assert_eq!(fills[&venue].len(), 1);
        assert_eq!(fills[&venue][0].last_px, Price::from("599.995"));
    }

    let direct = client.generate_mass_status(Some(5)).await.unwrap().unwrap();
    assert!(direct.reports_complete());

    let selected = client
        .generate_startup_mass_status(Some(5), &["AAPL.ALPACA".into()])
        .await
        .unwrap()
        .unwrap();
    assert!(selected.reports_complete());
    assert_eq!(selected.order_reports().len(), 1);
    assert!(selected.fill_reports().is_empty());
    server.abort();
}

#[tokio::test]
async fn startup_scope_only_reports_covered_flat_positions() {
    let app = Router::new().fallback(|| async { Json(json!([])) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let aapl = InstrumentId::from("AAPL.ALPACA");
    let msft = InstrumentId::from("MSFT.ALPACA");
    for id in [aapl, msft] {
        let mut equity = equity_aapl();
        equity.id = id;
        let instrument = InstrumentAny::Equity(equity);
        let fill = OrderFilledSpec::builder()
            .account_id(client.account_id())
            .instrument_id(id)
            .position_id(id.symbol.as_str().into())
            .build();
        let position = Position::new(&instrument, fill);
        let mut cache = cache.borrow_mut();
        cache.add_instrument(instrument).unwrap();
        cache.add_position(&position, OmsType::Netting).unwrap();
    }

    let mass = client
        .generate_startup_mass_status(None, &[aapl, "QQQ.ALPACA".into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mass.position_reports().len(), 1);
    assert!(mass.position_reports()[&aapl][0].quantity.is_zero());
    let all = client.generate_mass_status(None).await.unwrap().unwrap();
    assert_eq!(all.position_reports().len(), 2);
    assert!(all.position_reports()[&msft][0].quantity.is_zero());
    server.abort();
}

#[rstest]
#[case::external("external-filled", None)]
#[case::bound("   ", Some("LOCAL"))]
#[tokio::test]
async fn startup_retains_old_working_orders_and_resolves_fill_only_orders(
    #[case] echo: &'static str,
    #[case] bound: Option<&str>,
) {
    let fill_time = jiff::Timestamp::now().to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let fixture_origin = origin.clone();
    let fixture = tokio::spawn(async move {
        let resting = json!({
            "id": "old-resting", "client_order_id": "external-resting", "symbol": "QQQ",
            "asset_class": "us_equity", "type": "limit", "side": "buy", "time_in_force": "day",
            "status": "new", "qty": "1", "filled_qty": "0", "limit_price": "580.00",
            "created_at": "2026-11-18T15:30:00Z",
        });
        let filled = json!({
            "id": "old-filled", "client_order_id": echo, "symbol": "QQQ",
            "asset_class": "us_equity", "type": "limit", "side": "buy", "time_in_force": "day",
            "status": "filled", "qty": "1", "filled_qty": "1", "filled_avg_price": "650.00",
            "limit_price": "650.00", "created_at": "2026-11-18T15:30:00Z",
        });
        for _ in 0..5 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            let line = lines.next_line().await.unwrap().unwrap();
            let target = line.split_whitespace().nth(1).unwrap();
            let url = Url::parse(&fixture_origin).unwrap().join(target).unwrap();
            while lines
                .next_line()
                .await
                .unwrap()
                .is_some_and(|line| !line.is_empty())
            {}
            let has_after = url.query_pairs().any(|(key, _)| key == "after");
            let body = match url.path() {
                "/v2/orders" if url.query_pairs().any(|(k, v)| k == "status" && v == "open") => {
                    assert!(!has_after);
                    json!([resting])
                }
                "/v2/orders" => {
                    assert!(has_after);
                    json!([])
                }
                "/v2/orders/old-filled" => filled.clone(),
                "/v2/account/activities/FILL" => {
                    assert!(has_after);
                    json!([{
                        "id": "actual-fill", "order_id": "old-filled", "symbol": "QQQ",
                        "side": "buy", "qty": "1", "cum_qty": "1", "price": "650.00",
                        "transaction_time": fill_time,
                    }])
                }
                "/v2/positions" => json!([{
                    "symbol": "QQQ", "asset_class": "us_equity", "qty": "1", "side": "long",
                    "avg_entry_price": "650.00",
                }]),
                path => panic!("Unexpected fixture endpoint {path}"),
            }
            .to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let (client, cache) = execution_client(origin);
    let venue = VenueOrderId::from("old-filled");
    if let Some(id) = bound {
        bind_order(
            &client,
            &cache,
            InstrumentId::from("QQQ.ALPACA"),
            venue,
            ClientOrderId::from(id),
        );
    }
    let mass = client.generate_mass_status(Some(1)).await.unwrap().unwrap();
    assert!(mass.lookback_start().is_some() && mass.reports_complete());
    let orders = mass.order_reports();
    assert_eq!(orders.len(), 2);
    assert_eq!(
        orders[&VenueOrderId::from("old-resting")].order_status,
        OrderStatus::Accepted
    );
    assert_eq!(
        orders[&VenueOrderId::from("old-resting")].client_order_id,
        Some(ClientOrderId::from("external-resting")),
    );
    let expected = Some(ClientOrderId::from(bound.unwrap_or(echo)));
    assert_eq!(orders[&venue].client_order_id, expected);
    let fills = mass.fill_reports();
    let known = &fills[&venue];
    assert_eq!(known.len(), 1);
    assert_eq!(known[0].client_order_id, expected);
    assert_eq!(known[0].last_qty, Quantity::from(1));
    assert_eq!(known[0].last_px, Price::from("650.00"));
    let positions = mass.position_reports();
    let qqq = &positions[&InstrumentId::from("QQQ.ALPACA")][0];
    assert_eq!(qqq.quantity, Quantity::from(1));
    assert_eq!(qqq.avg_px_open.unwrap(), rust_decimal::Decimal::from(650));
    assert_eq!(
        qqq.avg_px_open_reconciliation,
        AvgPxReconciliation::OpeningOnly
    );
    fixture.await.unwrap();
}

#[rstest]
#[case::complete(StatusCode::OK, None)]
#[case::empty(StatusCode::OK, Some("stock"))]
#[case::unavailable(StatusCode::SERVICE_UNAVAILABLE, Some("stock"))]
#[case::earlier_missing(StatusCode::OK, Some("earlier"))]
#[case::earlier_unavailable(StatusCode::SERVICE_UNAVAILABLE, Some("earlier"))]
#[tokio::test]
async fn startup_limits_old_order_history_to_missing_executions(
    #[case] status: StatusCode,
    #[case] missing: Option<&'static str>,
) {
    const OLD: &str = "2020-01-01T00:00:00Z";
    const ORDERS: [&str; 8] = [
        "stock", "option", "covered", "cached", "earlier", "cash", "group", "amend",
    ];
    let before_startup = jiff::Timestamp::now();
    let symbol = |id: &str| {
        if id == "option" {
            "SPY270319C00650000"
        } else {
            "SPY"
        }
    };
    let (requests, mut queries) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/orders/{id}", get(move |Path(id): Path<String>| async move {
            let now = jiff::Timestamp::now().to_string();
            let mut row = order_row(&id);
            row["symbol"] = json!(symbol(&id));
            row["status"] = json!("filled");
            row["qty"] = json!("2");
            row["filled_qty"] = json!("2");
            row["created_at"] = json!(OLD);
            row["updated_at"] = json!(now);
            row["filled_at"] = json!(now);
            match id.as_str() {
                "option" => row["asset_class"] = json!("us_option"),
                "earlier" => row["filled_at"] = json!(before_startup.to_string()),
                "cash" => {
                    row["qty"] = json!(null);
                    row["notional"] = json!("1200");
                }
                "group" => row["order_class"] = json!("bracket"),
                "amend" => row["replaces"] = json!("previous"),
                "previous" => {
                    row["status"] = json!("replaced");
                    row["replaced_by"] = json!("amend");
                    row["filled_qty"] = json!("0");
                    row["filled_at"] = json!(null);
                }
                _ => {}
            }
            Json(row)
        }))
        .route("/v2/account/activities/FILL", get(move |Query(q): Query<HashMap<String, String>>| {
            let requests = requests.clone();
            async move {
                let activity = |id: &str, first: bool| {
                    let at = if first {
                        OLD.to_owned()
                    } else if id == "earlier" {
                        before_startup.to_string()
                    } else {
                        jiff::Timestamp::now().to_string()
                    };
                    json!({
                        "id":format!("{id}-{first}"), "order_id":id, "symbol":symbol(id),
                        "side":"buy", "qty":if id == "covered" {"2"} else {"1"},
                        "cum_qty":if first {"1"} else {"2"}, "price":"600", "transaction_time":at,
                    })
                };
                let Some(id) = q.get("order_id") else {
                    assert!(q.contains_key("after"));
                    return Ok(Json(json!(ORDERS.map(|id| activity(id, false)))));
                };
                requests.send(id.clone()).unwrap();
                assert!(!q.contains_key("after"));

                if Some(id.as_str()) == missing {
                    return if status.is_success() { Ok(Json(json!([]))) } else { Err(status) };
                }
                Ok(Json(json!([activity(id, true), activity(id, false)])))
            }
        }))
        .route("/v2/positions", get(|| async { Json(json!([])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let cached = limit_order(
        client.account_id(),
        "cached".into(),
        "cached".into(),
        2,
        true,
    );
    cache
        .borrow_mut()
        .add_order(cached, None, Some(client.client_id()), false)
        .unwrap();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let mass = client.generate_mass_status(Some(5)).await.unwrap().unwrap();
    let mut lookups = std::iter::from_fn(|| queries.try_recv().ok()).collect::<Vec<_>>();
    lookups.sort();
    assert_eq!(lookups, ["amend", "earlier", "option", "stock"]);
    assert_eq!(mass.reports_complete(), missing.is_none());
    assert_eq!(mass.order_reports().len(), ORDERS.len() + 1);
    let fills = mass.fill_reports();
    assert_eq!(fills.len(), ORDERS.len());
    assert_eq!(fills[&VenueOrderId::from("amend")].len(), 2);
    assert_eq!(fills[&VenueOrderId::from("cached")].len(), 1);
    assert_eq!(fills[&VenueOrderId::from("option")].len(), 2);

    for id in ["stock", "earlier"] {
        assert_eq!(
            fills[&VenueOrderId::from(id)].len(),
            if missing == Some(id) { 1 } else { 2 }
        );
    }

    // A standalone option recovers its missing history independently of the underlying
    let option = InstrumentId::from("SPY270319C00650000.ALPACA");
    let selected = client
        .generate_startup_mass_status(Some(5), &[option])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queries.try_recv().unwrap(), "option");
    assert!(queries.try_recv().is_err());
    assert!(selected.reports_complete());
    assert_eq!(selected.order_reports().len(), 1);
    assert_eq!(selected.fill_reports().len(), 1);
    assert_eq!(
        selected.fill_reports()[&VenueOrderId::from("option")].len(),
        2
    );
    assert_eq!(selected.position_reports().len(), 1);
    assert!(selected.position_reports()[&option][0].quantity.is_zero());
    server.abort();
}

#[rstest]
#[tokio::test]
async fn startup_backfill_advances_the_freshest_order_row(
    #[values("open", "all")] advanced: &'static str,
    #[values("partially_filled", "pending_replace")] status: &'static str,
) {
    const LATEST: &str = "2026-11-27T15:32:00Z";
    let (requests, mut queries) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/orders", get(move |Query(q): Query<HashMap<String, String>>| async move {
            let mut row = order_row("working");
            row["qty"] = json!("2");

            if q["status"] == advanced {
                row["status"] = json!(status);
                if status == "pending_replace" {
                    row["replaced_by"] = json!("candidate");
                }
                row["filled_qty"] = json!("1");
                row["filled_avg_price"] = json!("590");
            }
            Json([row])
        }))
        .route("/v2/account/activities/FILL", get(move |Query(q): Query<HashMap<String, String>>| async move {
            let Some(id) = q.get("order_id") else {
                return Json(json!([]));
            };
            requests.send(id.clone()).unwrap();
            Json(json!([
                {"id":"2","order_id":id,"symbol":"SPY","side":"buy","qty":"1",
                 "cum_qty":"2","price":"595","transaction_time":LATEST},
                {"id":"1","order_id":id,"symbol":"SPY","side":"buy","qty":"1",
                 "cum_qty":"1","price":"590","transaction_time":"2026-11-27T15:31:00Z"}
            ]))
        }))
        .route("/v2/positions", get(|| async { Json(json!([{
            "symbol":"SPY","asset_class":"us_equity","qty":"2","side":"long","avg_entry_price":"592.5"
        }])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let mass = client.generate_mass_status(Some(5)).await.unwrap().unwrap();
    let venue = VenueOrderId::from("working");
    assert_eq!(queries.try_recv().unwrap(), "working");
    assert!(queries.try_recv().is_err());
    assert!(mass.reports_complete());
    let report = &mass.order_reports()[&venue];
    assert_eq!(report.filled_qty, Quantity::from(2));
    assert_eq!(report.order_status, OrderStatus::Filled);
    assert_eq!(
        report.ts_last,
        LATEST.parse::<nautilus_core::UnixNanos>().unwrap()
    );
    assert!(report.avg_px.is_none());
    let fills = &mass.fill_reports()[&venue];
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].last_px, Price::from("590"));
    assert_eq!(fills[1].last_px, Price::from("595"));
    server.abort();
}

#[rstest]
#[case::no_fills(&[], true, None, false)]
#[case::repeated_fill(&[2, 2], true, None, false)]
#[case::distinct_fills(&[1, 2], true, None, true)]
#[case::newer_fills(&[1, 2, 3], true, None, true)]
#[case::newer_with_gap(&[1, 3], true, None, false)]
#[case::out_of_order(&[3, 1, 2, 3], true, None, true)]
#[case::old_order(&[], false, None, false)]
#[case::missing_predecessor(&[], true, Some("previous"), false)]
#[tokio::test]
async fn startup_checks_distinct_fills_for_standalone_orders(
    #[case] cumulative: &[u32],
    #[case] recent: bool,
    #[case] replaces: Option<&str>,
    #[case] complete: bool,
    #[values(("QQQ", "us_equity"), ("SPY261218C00650000", "us_option"))] asset: (
        &'static str,
        &'static str,
    ),
) {
    let (symbol, class) = asset;
    let now = jiff::Timestamp::now().to_string();
    let submitted = if recent { &now } else { "2020-01-01T00:00:00Z" };
    let filled = recent && cumulative.is_empty() && replaces.is_none();
    let order = json!({
        "id": "venue-a", "client_order_id": "client-a", "symbol": symbol, "asset_class": class,
        "order_class": "simple", "type": "limit", "side": "buy", "time_in_force": "gtc",
        "status": if filled { "filled" } else { "partially_filled" }, "qty": if filled { "2" } else { "5" }, "filled_qty": "2", "limit_price": "10",
        "created_at": submitted, "submitted_at": submitted, "replaces": replaces,
    });
    let fills = cumulative
        .iter()
        .map(|qty| {
            json!({
                "id": format!("fill-{qty}"), "order_id": "venue-a", "symbol": symbol, "side": "buy",
                "qty": "1", "cum_qty": qty.to_string(), "price": "10", "transaction_time": now,
            })
        })
        .collect::<Vec<_>>();
    let lookups = Arc::new(AtomicUsize::new(0));
    let observed = lookups.clone();
    let router = Router::new()
        .route("/v2/orders", get(move |Query(query): Query<HashMap<String, String>>| async move {
            let include = if query["status"] == "open" { !filled } else { recent };
            Json(if include { vec![order] } else { Vec::new() })
        }))
        .route("/v2/account/activities/FILL", get(move |Query(query): Query<HashMap<String, String>>| async move {
            if let Some(id) = query.get("order_id") {
                assert_eq!(id, "venue-a");
                assert!(!query.contains_key("after"));
                observed.fetch_add(1, Ordering::SeqCst);
            }
            Json(fills)
        }))
        .route("/v2/positions", get(move || async move { Json(json!([{
            "symbol": symbol, "asset_class": class, "qty": "2", "side": "long", "avg_entry_price": "10"
        }])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mass = client
        .generate_mass_status(Some(60))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mass.reports_complete(), complete);
    assert_eq!(mass.order_reports().len(), 1);
    let report = &mass.order_reports()[&VenueOrderId::from("venue-a")];
    let expected = cumulative.iter().copied().max().unwrap_or_default().max(2);
    assert_eq!(report.filled_qty, Quantity::from(i64::from(expected)));
    assert_eq!(mass.position_reports().len(), 1);
    assert_eq!(
        mass.fill_reports().values().map(Vec::len).sum::<usize>(),
        cumulative.iter().collect::<HashSet<_>>().len()
    );
    assert_eq!(
        lookups.load(Ordering::SeqCst),
        usize::from(!complete && replaces.is_none())
    );
    server.abort();
}

#[rstest]
#[case::no_fills(&[], None, None)]
#[case::predecessor_only(&["A"], None, None)]
#[case::current_only(&["B"], Some("B"), None)]
#[case::complete(&["A", "B"], None, None)]
#[case::older_predecessor(&["A", "B"], Some("A"), None)]
#[case::missing_current(&["A", "B"], Some("B"), None)]
#[case::lagging(&["A", "B"], Some("B"), Some(StatusCode::OK))]
#[case::unavailable(&["A", "B"], Some("B"), Some(StatusCode::SERVICE_UNAVAILABLE))]
#[tokio::test]
async fn startup_checks_closed_replacement_fills(
    #[case] executions: &'static [&'static str],
    #[case] missing: Option<&'static str>,
    #[case] empty_response: Option<StatusCode>,
    #[values(("canceled", OrderStatus::Canceled), ("expired", OrderStatus::Expired))] close: (
        &'static str,
        OrderStatus,
    ),
) {
    let now = jiff::Timestamp::now();
    let older = missing == Some("A");
    let submitted = if older {
        now - Duration::from_secs(600)
    } else {
        now
    };
    let mut a = order_row("A");
    let mut b = order_row("B");
    a["qty"] = json!("5");
    a["created_at"] = json!(submitted.to_string());
    a["status"] = json!("replaced");
    a["replaced_by"] = json!("B");
    a["filled_qty"] = json!(usize::from(executions.contains(&"A")).to_string());
    b["qty"] = json!("5");
    b["created_at"] = json!(now.to_string());
    b["status"] = json!(close.0);
    b["replaces"] = json!("A");
    b["filled_qty"] = json!(executions.len().to_string());
    let fills: Vec<_> = executions
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let time = if *id == "A" { submitted } else { now };
            json!({
                "id": format!("fill-{id}"), "order_id":id, "symbol":"SPY", "side":"buy",
                "qty":"1", "cum_qty":(i + 1).to_string(), "price":"599.99", "transaction_time":time.to_string(),
            })
        })
        .collect();

    let (tx, mut reads) = mpsc::unbounded_channel();
    let prior = a.clone();
    let app = Router::new()
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                Json(if q["status"] == "open" {
                    vec![]
                } else if older || executions.is_empty() {
                    vec![b]
                } else {
                    vec![b, a]
                })
            }),
        )
        .route(
            "/v2/orders/A",
            get(async move || {
                assert!(older);
                Json(prior)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                if let Some(id) = q.get("order_id") {
                    tx.send(id.clone()).unwrap();
                    if let Some(status) = empty_response {
                        return (status, Json(Vec::new()));
                    }
                    return (
                        StatusCode::OK,
                        Json(
                            fills
                                .into_iter()
                                .filter(|row| row["order_id"] == *id)
                                .collect::<Vec<_>>(),
                        ),
                    );
                }
                // An overlapping page must not hide a missing execution on another UUID
                let mut page: Vec<_> = fills
                    .into_iter()
                    .filter(|row| row["order_id"].as_str() != missing)
                    .collect();
                page.extend_from_within(..);
                (StatusCode::OK, Json(page))
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());

    let mass = client.generate_mass_status(Some(5)).await.unwrap().unwrap();
    assert_eq!(reads.try_recv().ok().as_deref(), missing);
    assert!(reads.try_recv().is_err());
    assert_eq!(mass.reports_complete(), empty_response.is_none());
    let reports = mass.order_reports();
    let current = &reports[&VenueOrderId::from("B")];
    assert_eq!(current.order_status, close.1);
    assert_eq!(current.filled_qty, Quantity::from(executions.len() as i64));
    let history = client.venue_order_ids(&mass);
    if executions.is_empty() {
        assert_eq!(reports.len(), 1);
        assert!(history.is_none());
    } else {
        assert_eq!(reports.len(), 2);
        assert_eq!(
            history.unwrap()[&current.client_order_id.unwrap()],
            [VenueOrderId::from("A"), VenueOrderId::from("B")]
        );
    }
    let fills = mass.fill_reports();
    assert_eq!(
        fills.len(),
        executions.len() - usize::from(empty_response.is_some())
    );
    for (id, group) in fills {
        assert!(executions.contains(&id.as_str()));
        assert_eq!(group.len(), 1);
        assert_eq!(group[0].client_order_id, current.client_order_id);
        assert_eq!(group[0].last_qty, Quantity::from(1));
    }
    server.abort();
}

#[rstest]
#[case::unavailable(None)]
#[case::wrong_order(Some(("order_id", "another")))]
#[case::wrong_symbol(Some(("symbol", "QQQ")))]
#[case::wrong_side(Some(("side", "sell")))]
#[case::overfill(Some(("cum_qty", "3")))]
#[tokio::test]
async fn startup_isolates_failed_history_reads_and_rejects_conflicting_fills(
    #[case] conflict: Option<(&'static str, &'static str)>,
) {
    let app = Router::new()
        .route(
            "/v2/orders",
            get(|| async {
                let rows = ["first", "second"].map(|id| {
                    let mut row = order_row(id);
                    row["status"] = json!("partially_filled");
                    row["qty"] = json!("2");
                    row["filled_qty"] = json!("1");
                    row
                });
                Json(rows)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                let Some(id) = q.get("order_id") else {
                    return Ok(Json(json!([])));
                };
                let mut fill = json!({
                    "id":id, "order_id":id, "symbol":"SPY", "side":"buy", "qty":"1",
                    "cum_qty":"1", "price":"599.99", "transaction_time":"2026-11-27T15:31:00Z",
                });

                if id == "first" {
                    let Some((field, value)) = conflict else {
                        return Err(StatusCode::SERVICE_UNAVAILABLE);
                    };
                    fill[field] = json!(value);
                }
                Ok(Json(json!([fill])))
            }),
        )
        .route(
            "/v2/positions",
            get(|| async {
                Json(json!([{
                    "symbol":"SPY", "asset_class":"us_equity", "qty":"2", "side":"long",
                    "avg_entry_price":"599.99"
                }]))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let result = client.generate_mass_status(Some(5)).await;

    if conflict.is_some() {
        assert!(result.unwrap_err().to_string().contains("first"));
    } else {
        let mass = result.unwrap().unwrap();
        assert!(!mass.reports_complete());
        assert_eq!(mass.order_reports().len(), 2);
        assert_eq!(mass.fill_reports().len(), 1);
        assert_eq!(
            mass.fill_reports()[&VenueOrderId::from("second")][0].last_px,
            Price::from("599.99")
        );
        assert_eq!(mass.position_reports().len(), 1);
    }
    server.abort();
}

#[rstest]
#[case::working_only(true)]
#[case::full_history(false)]
#[tokio::test]
async fn periodic_checks_keep_working_orders_and_filter_terminals_by_update(
    #[case] open_only: bool,
    #[values(false, true)] worker: bool,
) {
    const OLD: &str = "2026-11-24T15:00:00Z";
    const TODAY: &str = "2026-11-27T14:45:00Z";
    const START: &str = "2026-11-27T16:00:00Z";
    const END: &str = "2026-11-27T17:00:00Z";
    let order = |id: &str, tif: &str, status: &str, submitted: &str, updated: &str| {
        json!({
            "id": id, "client_order_id": id, "symbol": "SPY", "asset_class": "us_equity",
            "type": "limit", "side": "buy", "time_in_force": tif, "status": status,
            "qty": "1", "filled_qty": "0", "limit_price": "600.00",
            "created_at": submitted, "submitted_at": submitted, "updated_at": updated,
        })
    };

    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    let route = get(move |Query(query): Query<HashMap<String, String>>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            assert_eq!(query["status"], if open_only { "open" } else { "all" });
            assert_eq!(query["symbols"], "SPY");
            assert!(!query.contains_key("after") && !query.contains_key("until"));

            if !open_only && !query.contains_key("after_order_id") {
                // One page of unrelated terminal orders. Notional orders have no
                // base qty and should never be mapped outside the report window.
                let rows: Vec<_> = (0..500)
                    .map(|i| {
                        let mut row = order(&format!("inactive-{i}"), "day", "canceled", OLD, OLD);
                        row["qty"] = json!(null);
                        row["notional"] = json!("100");
                        row
                    })
                    .collect();
                return Json(rows);
            }
            if !open_only {
                assert_eq!(query["after_order_id"], "inactive-499");
            }
            let mut rows = vec![
                order("old-gtc", "gtc", "new", OLD, OLD),
                notional_row("external-working", "new", "0", TODAY),
                order("old-pending", "gtc", "pending_new", OLD, OLD),
            ];
            if !open_only {
                rows.extend([
                    order("canceled-at-start", "gtc", "canceled", OLD, START),
                    order("expired-at-end", "gtc", "expired", OLD, END),
                    order(
                        "closed-after",
                        "gtc",
                        "canceled",
                        OLD,
                        "2026-11-27T17:00:01Z",
                    ),
                ]);
            }
            rows.push(order("long-day", "day", "new", TODAY, TODAY));
            Json(rows)
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/v2/orders", route))
            .await
            .unwrap();
    });

    let command = GenerateOrderStatusReports::new(
        UUID4::new(),
        END.parse().unwrap(),
        open_only,
        Some(InstrumentId::from("SPY.ALPACA")),
        Some(START.parse().unwrap()),
        Some(END.parse().unwrap()),
        None,
        None,
    );
    let (client, _) = execution_client(origin);
    let reports = if worker {
        collect(client.generate_order_status_reports_task(&command).unwrap()).await
    } else {
        client.generate_order_status_reports(&command).await
    }
    .unwrap();
    let actual: Vec<_> = reports
        .iter()
        .map(|report| report.venue_order_id.as_str())
        .collect();
    let mut expected = vec!["old-gtc", "old-pending"];
    if !open_only {
        expected.extend(["canceled-at-start", "expired-at-end"]);
    }
    expected.push("long-day");
    assert_eq!(actual, expected);
    assert_eq!(
        requests.load(Ordering::Relaxed),
        if open_only { 1 } else { 2 }
    );
    server.abort();
}

#[rstest]
#[case::complete(false)]
#[case::cancel(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_query_finishes_while_second_order_page_is_pending(#[case] cancel: bool) {
    let page_two = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let list = get({
        let page_two = page_two.clone();
        let release = release.clone();
        move |Query(query): Query<HashMap<String, String>>| {
            let page_two = page_two.clone();
            let release = release.clone();
            async move {
                if query.contains_key("after_order_id") {
                    page_two.notify_one();
                    release.notified().await;
                    return Json(Vec::new());
                }
                Json((0..500).map(|i| order_row(&format!("order-{i}"))).collect())
            }
        }
    });
    let app = Router::new().route("/v2/orders", list).route(
        "/v2/orders/probe",
        get(|| async { Json(order_row("probe")) }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    let (client, cache) = execution_client(origin);
    let instrument = InstrumentId::from("SPY.ALPACA");
    let cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        0.into(),
        true,
        Some(instrument),
        None,
        None,
        None,
        None,
    );
    let task = client.generate_order_status_reports_task(&cmd).unwrap();
    let caller = std::thread::current().id();
    let worker = tokio::spawn(async move {
        assert_ne!(std::thread::current().id(), caller);
        task.collection.await;
    });
    let deadline = Duration::from_secs(5);
    timeout(deadline, page_two.notified()).await.unwrap();
    client
        .query_order(QueryOrder::new(
            TraderId::from("TEST-001"),
            None,
            StrategyId::from("TEST-001"),
            instrument,
            ClientOrderId::from("probe"),
            Some(VenueOrderId::from("probe")),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    let event = timeout(deadline, events.recv()).await.unwrap().unwrap();
    assert!(
        matches!(event, ExecutionEvent::Report(ExecutionReport::Order(report)) if report.venue_order_id == VenueOrderId::from("probe"))
    );
    if cancel {
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        release.notify_one();
        assert!((task.finish)().is_err());
    } else {
        release.notify_one();
        timeout(deadline, worker).await.unwrap().unwrap();
        let venue = VenueOrderId::from("order-0");
        let local = ClientOrderId::from("LOCAL");
        bind_order(&client, &cache, instrument, venue, local);
        let reports = (task.finish)().unwrap();
        assert_eq!(reports.len(), 500);
        let report = reports.iter().find(|r| r.venue_order_id == venue).unwrap();
        assert_eq!(report.client_order_id, Some(local));
    }
    assert!(events.try_recv().is_err());
    server.abort();
}

#[rstest]
#[case::missing(None, "A", OrderStatus::PendingUpdate)]
#[case::queued(Some("pending_new"), "A", OrderStatus::PendingUpdate)]
#[case::accepted(Some("accepted"), "A", OrderStatus::PendingUpdate)]
#[case::confirmed(Some("new"), "B", OrderStatus::Accepted)]
#[tokio::test]
async fn replacement_bulk_selects_current_order_across_pages(
    #[case] successor: Option<&'static str>,
    #[case] expected: &str,
    #[case] status: OrderStatus,
    #[values(false, true)] reverse: bool,
) {
    let mut a = order_row("A");
    a["status"] = json!("pending_replace");
    a["replaced_by"] = json!("B");
    let mut b = order_row("B");
    b["replaces"] = json!("A");
    b["status"] = json!(successor);
    let mut rows = vec![a];
    if successor.is_some() {
        rows.push(b);
    }
    if reverse {
        rows.reverse();
    }
    let app = Router::new().route(
        "/v2/orders",
        get(move |Query(q): Query<HashMap<String, String>>| async move {
            if q.contains_key("after_order_id") {
                return Json(rows[1..].to_vec());
            }
            let mut page = vec![rows[0].clone()];
            for i in 1..500 {
                let mut other = order_row(&format!("other-{i}"));
                other["symbol"] = json!("QQQ");
                page.push(other);
            }
            Json(page)
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    for open_only in [true, false] {
        let cmd = GenerateOrderStatusReports::new(
            UUID4::new(),
            0.into(),
            open_only,
            Some("SPY.ALPACA".into()),
            None,
            None,
            None,
            None,
        );
        let reports = if open_only {
            collect(client.generate_order_status_reports_task(&cmd).unwrap()).await
        } else {
            client.generate_order_status_reports(&cmd).await
        }
        .unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].venue_order_id.as_str(), expected);
        assert_eq!(reports[0].order_status, status);
    }
    server.abort();
}

#[tokio::test]
async fn original_fill_wins_over_pending_replacement() {
    let mut a = order_row("A");
    a["status"] = json!("filled");
    a["filled_qty"] = json!("1");
    a["filled_avg_price"] = json!("600");
    a["replaced_by"] = json!("B");
    let mut b = order_row("B");
    b["replaces"] = json!("A");
    b["status"] = json!("pending_new");
    let app = Router::new().route("/v2/orders", get(async move || Json(vec![b, a])));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        0.into(),
        false,
        None,
        None,
        None,
        None,
        None,
    );
    let reports = client.generate_order_status_reports(&cmd).await.unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id.as_str(), "A");
    assert_eq!(reports[0].order_status, OrderStatus::Filled);
    server.abort();
}

#[rstest]
#[case::candidate("pending_replace", "pending_new", Some("A"))]
#[case::rejected("pending_replace", "rejected", Some("A"))]
#[case::confirmed("pending_replace", "new", Some("B"))]
#[case::unresolved("replaced", "pending_new", None)]
#[tokio::test]
async fn startup_selects_the_working_order_during_replacement(
    #[case] original: &str,
    #[case] status: &str,
    #[case] current: Option<&str>,
) {
    let mut a = order_row("A");
    a["status"] = json!(original);
    a["replaced_by"] = json!("B");
    let mut b = order_row("B");
    b["replaces"] = json!("A");
    b["status"] = json!(status);
    let app = Router::new()
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                Json(if q["status"] == "open" {
                    vec![a]
                } else {
                    vec![b]
                })
            }),
        )
        .fallback(|| async { Json(json!([])) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, cache) =
        execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let mut equity = equity_aapl();
    equity.id = "SPY.ALPACA".into();
    cache.borrow_mut().add_instrument(equity.into()).unwrap();
    let (tx, _events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    client.start().unwrap();
    let mass = client
        .generate_startup_mass_status(Some(5), &[])
        .await
        .unwrap()
        .unwrap();
    let reports = mass.order_reports();
    let working: Vec<_> = reports
        .values()
        .filter(|row| !row.order_status.is_closed())
        .collect();
    assert_eq!(mass.reports_complete(), current.is_some());
    if let Some(current) = current {
        assert_eq!(working.len(), 1);
        assert_eq!(working[0].venue_order_id.as_str(), current);
        assert_eq!(working[0].order_status, OrderStatus::Accepted);
    } else {
        assert!(working.is_empty());
    }
    server.abort();
}

#[rstest]
#[case::claimed("replaced", "pending_new", false)]
#[case::claimed_accepted("replaced", "accepted", false)]
#[case::hidden_original("new", "pending_new", false)]
#[case::tracked("replaced", "pending_new", true)]
#[case::tracked_accepted("replaced", "accepted", true)]
#[case::working_original("pending_replace", "pending_new", true)]
#[case::accepted_proposal("pending_replace", "accepted", true)]
#[case::missing_proposal("pending_replace", "missing", true)]
#[tokio::test]
async fn startup_checks_managed_replacements(
    #[case] prior_status: &str,
    #[case] status: &str,
    #[case] cached: bool,
) {
    let mut original = order_row("original");
    original["status"] = json!(prior_status);
    original["replaced_by"] = json!("candidate");
    let mut rows = vec![original];
    if status != "missing" {
        let mut next = order_row("candidate");
        next["replaces"] = json!("original");
        next["status"] = json!(status);
        rows.push(next);
    }
    let app = Router::new()
        .route("/v2/orders", get(async move || Json(rows)))
        .route("/v2/orders/candidate", get(async || StatusCode::NOT_FOUND))
        .fallback(|| async { Json(json!([])) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, cache) =
        execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let spy = InstrumentId::from("SPY.ALPACA");
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    client.start().unwrap();

    if cached {
        let mut equity = equity_aapl();
        equity.id = spy;
        cache.borrow_mut().add_instrument(equity.into()).unwrap();
        bind_order(&client, &cache, spy, "original".into(), "original".into());
    } else {
        cache
            .borrow_mut()
            .set_external_order_claims("OWNER-001".into(), &[spy])
            .unwrap();
    }
    let result = client.generate_startup_mass_status(None, &[spy]).await;
    if prior_status == "pending_replace" {
        let mass = result.unwrap().unwrap();
        assert_eq!(mass.order_reports().len(), 1);
        assert_eq!(
            mass.order_reports()[&VenueOrderId::from("original")].order_status,
            OrderStatus::PendingUpdate
        );
        let order = cache.borrow().order_owned(&"original".into()).unwrap();
        client
            .cancel_order(CancelOrder::new(
                order.trader_id(),
                Some(client.client_id()),
                order.strategy_id(),
                spy,
                order.client_order_id(),
                order.venue_order_id(),
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap();
        assert!(matches!(events.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::CancelDenied(event)) if event.reason.contains("awaiting replacement")
        ));
    } else {
        let message = result.unwrap_err().to_string();
        assert!(
            message.contains("unconfirmed replacement")
                && message.contains("candidate")
                && message.contains("SPY.ALPACA"),
            "{message}"
        );
    }
    server.abort();
}

fn bind_order(
    client: &AlpacaExecutionClient,
    cache: &RefCell<Cache>,
    instrument: InstrumentId,
    venue: VenueOrderId,
    local: ClientOrderId,
) {
    let mut order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(instrument)
        .client_order_id(local)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .build();
    order
        .apply(TestOrderEventStubs::submitted(&order, client.account_id()))
        .unwrap();
    order
        .apply(TestOrderEventStubs::accepted(
            &order,
            client.account_id(),
            venue,
        ))
        .unwrap();
    let strategy = order.strategy_id();
    cache
        .borrow_mut()
        .add_order(order, None, Some(client.client_id()), false)
        .unwrap();
    client.register_external_order(local, venue, instrument, strategy, 0.into());
}

fn order_row(id: &str) -> serde_json::Value {
    json!({"id":id, "client_order_id":id, "symbol":"SPY", "asset_class":"us_equity",
        "type":"limit", "side":"buy", "time_in_force":"day", "status":"new", "qty":"1",
        "filled_qty":"0", "limit_price":"600.00", "created_at":"2026-11-27T15:30:00Z"})
}

#[tokio::test]
async fn spread_and_unscoped_fill_queries_stay_inline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, Router::new()).into_future());
    let spread = new_generic_spread_id(&[
        ("SPY270115C00600000.ALPACA".into(), 1),
        ("SPY270115C00605000.ALPACA".into(), -1),
    ])
    .unwrap();
    let venue = VenueOrderId::from("PARENT");
    let local = ClientOrderId::from("LOCAL");
    bind_order(&client, &cache, spread, venue, local);
    let query = status_query(spread, local, Some(venue));
    assert!(client.generate_order_status_report_task(&query).is_none());

    for instrument in [None, Some(spread)] {
        for target in [None, Some(venue)] {
            let cmd = fill_query(instrument, target);
            assert!(client.generate_fill_reports_task(&cmd).is_none());
        }
    }

    server.abort();
}

#[rstest]
#[case::equity("SPY", "us_equity", "simple", StatusCode::OK)]
#[case::option("SPY270115C00600000", "us_option", "simple", StatusCode::OK)]
#[case::bracket("SPY", "us_equity", "bracket", StatusCode::OK)]
#[case::oto("SPY", "us_equity", "oto", StatusCode::OK)]
#[case::oco("SPY", "us_equity", "oco", StatusCode::OK)]
#[case::absent("SPY", "us_equity", "simple", StatusCode::NOT_FOUND)]
#[case::unavailable("SPY", "us_equity", "simple", StatusCode::SERVICE_UNAVAILABLE)]
#[tokio::test]
async fn targeted_report_for_a_bound_order(
    #[case] symbol: &'static str,
    #[case] asset: &'static str,
    #[case] class: &'static str,
    #[case] status: StatusCode,
    #[values(false, true)] worker: bool,
) {
    let (calls, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().fallback(move |uri: axum::http::Uri| {
        calls.send(uri).unwrap();
        async move {
            let mut row = order_row("broker");
            row["symbol"] = json!(symbol);
            row["asset_class"] = json!(asset);
            row["order_class"] = json!(class);
            (status, Json(row))
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let instrument = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    let venue = VenueOrderId::from("broker");
    let local = ClientOrderId::from("LOCAL");
    let query = status_query(instrument, local, None);
    assert!(client.generate_order_status_report_task(&query).is_none());
    bind_order(&client, &cache, instrument, venue, local);
    let result = targeted_report(&client, &query, worker).await;
    match status {
        StatusCode::NOT_FOUND => assert!(result.unwrap().is_none()),
        StatusCode::OK => {
            let report = result.unwrap().unwrap();
            assert_eq!(report.instrument_id, instrument);
            assert_eq!(report.client_order_id, Some(local));
            assert_eq!(report.venue_order_id, venue);
            assert_eq!(report.order_status, OrderStatus::Accepted);
            assert_eq!(report.quantity, Quantity::from(1));
            assert_eq!(report.filled_qty, Quantity::from(0));
        }
        _ => assert!(result.is_err()),
    }
    assert_eq!(requests.try_recv().unwrap().path(), "/v2/orders/broker");
    assert!(requests.try_recv().is_err());
    server.abort();
}

#[rstest]
#[case::stale_order(StatusCode::OK)]
#[case::stale_absence(StatusCode::NOT_FOUND)]
#[tokio::test]
async fn targeted_status_rechecks_the_cached_order_at_finish(#[case] status: StatusCode) {
    let app = Router::new().route(
        "/v2/orders/A",
        get(async move || (status, Json(order_row("A")))),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let local = ClientOrderId::from("LOCAL");
    let venue = VenueOrderId::from("A");
    let instrument = InstrumentId::from("SPY.ALPACA");
    bind_order(&client, &cache, instrument, venue, local);
    let query = status_query(instrument, local, Some(venue));
    let task = client.generate_order_status_report_task(&query).unwrap();
    tokio::spawn(task.collection).await.unwrap();
    let close = TestOrderEventStubs::canceled(
        &cache.borrow().order_ref(&local).unwrap(),
        client.account_id(),
        Some(venue),
    );
    cache.borrow_mut().update_order(&close).unwrap();
    assert!((task.finish)().is_err());
    server.abort();
}

fn limit_order(
    account: AccountId,
    local: ClientOrderId,
    venue: VenueOrderId,
    quantity: i64,
    booked: bool,
) -> OrderAny {
    let instrument = InstrumentId::from("SPY.ALPACA");
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(instrument)
        .client_order_id(local)
        .side(OrderSide::Buy)
        .price(Price::from("600"))
        .quantity(Quantity::from(quantity))
        .build();
    order
        .apply(TestOrderEventStubs::submitted(&order, account))
        .unwrap();
    order
        .apply(TestOrderEventStubs::accepted(&order, account, venue))
        .unwrap();
    if booked {
        order
            .apply(OrderEventAny::Filled(
                OrderFilledSpec::builder()
                    .instrument_id(instrument)
                    .client_order_id(local)
                    .account_id(account)
                    .venue_order_id(venue)
                    .order_type(OrderType::Limit)
                    .last_qty(Quantity::from(1))
                    .last_px(Price::from("600"))
                    .build(),
            ))
            .unwrap();
    }
    order
}

fn bind_replacement_chain(client: &AlpacaExecutionClient, cache: &RefCell<Cache>, booked: bool) {
    let account = client.account_id();
    let local = ClientOrderId::from("LOCAL");
    let mut order = limit_order(account, local, "A".into(), 4, booked);
    let instrument = order.instrument_id();
    for id in ["B", "C"] {
        order
            .apply(OrderEventAny::Updated(
                OrderUpdatedSpec::builder()
                    .instrument_id(instrument)
                    .client_order_id(local)
                    .account_id(account)
                    .venue_order_id(id.into())
                    .quantity(order.quantity())
                    .price(Price::from("600"))
                    .build(),
            ))
            .unwrap();
    }
    let strategy = order.strategy_id();
    cache
        .borrow_mut()
        .add_order(order, None, Some(client.client_id()), false)
        .unwrap();
    client.register_external_order(local, "C".into(), instrument, strategy, 0.into());
}

#[rstest]
#[case::unbooked(false, &["A", "B", "C"])]
#[case::first_booked(true, &["B", "C"])]
#[tokio::test]
async fn startup_orders_unbooked_fills_before_cached_replacement_close(
    #[case] booked: bool,
    #[case] expected: &[&str],
) {
    let now = jiff::Timestamp::now().to_string();
    let mut rows = Vec::new();
    for (id, previous, next, filled) in [
        ("C", Some("B"), None, "3"),
        ("A", None, Some("B"), "1"),
        ("B", Some("A"), Some("C"), "2"),
    ] {
        let mut row = order_row(id);
        row["status"] = json!(if next.is_some() {
            "replaced"
        } else {
            "expired"
        });
        row["qty"] = json!("4");
        row["filled_qty"] = json!(filled);
        row["created_at"] = json!(now);
        row["replaces"] = json!(previous);
        row["replaced_by"] = json!(next);
        rows.push(row);
    }
    let (tx, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/orders",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                Json(if q["status"] == "open" { vec![] } else { rows })
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                let (id, cumulative) = if let Some(id) = q.get("order_id") {
                    tx.send(id.clone()).unwrap();
                    (id.as_str(), if id == "A" { "1" } else { "2" })
                } else {
                    ("C", "3")
                };
                Json(json!([{
                    "id":id, "order_id":id, "symbol":"SPY", "side":"buy", "qty":"1",
                    "cum_qty":cumulative, "price":"600", "transaction_time":now,
                }]))
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    bind_replacement_chain(&client, &cache, booked);

    let mass = client.generate_mass_status(Some(5)).await.unwrap().unwrap();
    assert!(mass.reports_complete());
    assert!(client.venue_order_ids(&mass).is_none());
    let reports = mass.order_reports();
    let ids = reports.keys().map(VenueOrderId::as_str).collect::<Vec<_>>();
    assert_eq!(ids, expected);
    assert!(
        reports
            .values()
            .all(|report| report.client_order_id == Some("LOCAL".into()))
    );
    let fills = mass.fill_reports();
    assert_eq!(fills.len(), expected.len());
    for id in expected {
        assert_eq!(fills[&VenueOrderId::from(*id)].len(), 1);
    }
    let reads = std::iter::from_fn(|| reads.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(reads, &expected[..expected.len() - 1]);
    server.abort();
}

#[rstest]
#[case::rerouted_open(true, "pending_new", OrderStatus::Submitted)]
#[case::rerouted_all(false, "pending_new", OrderStatus::Submitted)]
#[case::rejected(false, "rejected", OrderStatus::Rejected)]
#[tokio::test]
async fn bulk_reports_keep_current_replacement(
    #[case] open_only: bool,
    #[case] status: &str,
    #[case] expected: OrderStatus,
) {
    let mut current = order_row("C");
    current["replaces"] = json!("B");
    current["qty"] = json!("4");
    current["status"] = json!(status);
    let app = Router::new().route("/v2/orders", get(async move || Json(vec![current])));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    bind_replacement_chain(&client, &cache, false);

    let cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        0.into(),
        open_only,
        None,
        None,
        None,
        None,
        None,
    );
    let reports = if open_only {
        collect(client.generate_order_status_reports_task(&cmd).unwrap()).await
    } else {
        client.generate_order_status_reports(&cmd).await
    }
    .unwrap();
    server.abort();

    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].client_order_id, Some("LOCAL".into()));
    assert_eq!(reports[0].venue_order_id, VenueOrderId::from("C"));
    assert_eq!(reports[0].order_status, expected);
}

#[rstest]
#[tokio::test]
async fn independent_fill_reports_keep_replacement_uuid_and_window(
    #[values(false, true)] worker: bool,
) {
    let (reads, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/v2/account/activities/FILL",
        get(async move |Query(q): Query<HashMap<String, String>>| {
            reads.send(q["order_id"].clone()).unwrap();
            let fill = |id: &str, time: &str| {
                json!({
                    "id":id, "order_id":id, "symbol":"SPY", "side":"buy", "qty":"1",
                    "cum_qty":"1", "price":"600", "transaction_time":time,
                })
            };
            Json(vec![
                fill("A", "2026-11-27T15:30:01Z"),
                fill("C", "2026-11-27T15:30:01Z"),
                fill("C", "2026-11-27T15:30:02Z"),
            ])
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    let (client, cache) = execution_client(origin);
    bind_replacement_chain(&client, &cache, false);
    let time = "2026-11-27T15:30:01Z".parse().unwrap();
    for id in ["C", "A"] {
        let cmd = GenerateFillReports::new(
            UUID4::new(),
            0.into(),
            Some("SPY.ALPACA".into()),
            Some(id.into()),
            Some(time),
            Some(time),
            None,
            None,
        );
        let fills = if worker {
            collect(client.generate_fill_reports_task(&cmd).unwrap()).await
        } else {
            client.generate_fill_reports(cmd).await
        }
        .unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].venue_order_id, VenueOrderId::from(id));
        assert_eq!(fills[0].ts_event, time);
        assert_eq!(requests.try_recv().unwrap(), id);
        assert!(requests.try_recv().is_err());
        assert!(events.try_recv().is_err());
    }
    server.abort();
}

#[rstest]
#[case::complete(StatusCode::OK)]
#[case::missing_order(StatusCode::NOT_FOUND)]
#[case::failed_page(StatusCode::SERVICE_UNAVAILABLE)]
#[tokio::test]
async fn instrument_fill_reports_filter_pages_before_order_lookups(#[case] status: StatusCode) {
    const SYMBOL: &str = "SPY270115C00600000";
    const TIME: &str = "2026-11-27T15:30:00Z";
    let (lookups, mut requests) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert!(!q.contains_key("order_id"));
                let ids = match q.get("page_token").map(String::as_str) {
                    None => 0..100,
                    Some("99") if status == StatusCode::SERVICE_UNAVAILABLE => return Err(status),
                    Some("99") => 100..102,
                    cursor => panic!("Unexpected fill cursor {cursor:?}"),
                };
                let rows = ids.map(|id| {
                    let (order, symbol, cumulative) = match id {
                        99 => ("option", SYMBOL, 1),
                        100 => ("option", SYMBOL, 2),
                        101 => ("leg", SYMBOL, 1),
                        _ => ("stock", "SPY", id + 1),
                    };
                    json!({
                        "id":id.to_string(), "order_id":order, "symbol":symbol, "side":"buy",
                        "qty":"1", "cum_qty":cumulative.to_string(), "price":"2.405",
                        "transaction_time":TIME,
                    })
                });
                Ok(Json(rows.collect::<Vec<_>>()))
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                lookups.send(id.clone()).unwrap();
                if status == StatusCode::NOT_FOUND {
                    return Err(status);
                }
                let mut order = order_row(&id);
                order["symbol"] = json!(SYMBOL);
                order["asset_class"] = json!("us_option");
                order["order_class"] = json!(if id == "leg" { "mleg" } else { "simple" });
                order["status"] = json!("filled");
                order["qty"] = json!(if id == "leg" { "1" } else { "2" });
                order["filled_qty"] = order["qty"].clone();
                Ok(Json(order))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let instrument = InstrumentId::from("SPY270115C00600000.ALPACA");
    let mut cmd = fill_query(Some(instrument), None);
    cmd.start = Some(TIME.parse().unwrap());
    cmd.end = cmd.start;

    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let inline = client.generate_fill_reports(cmd.clone()).await;
    let worker = collect(client.generate_fill_reports_task(&cmd).unwrap()).await;
    let ids: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    server.abort();

    if status != StatusCode::OK {
        let error = inline.unwrap_err().to_string();
        assert!(error.contains(&status.as_u16().to_string()));
        assert_eq!(worker.unwrap_err().to_string(), error);
        return;
    }

    assert_eq!(ids, ["option", "leg", "option", "leg"]);
    let inline = inline.unwrap();
    assert_same_fills(worker.unwrap(), &inline);
    assert_eq!(inline.len(), 2);
    assert_ne!(inline[0].trade_id, inline[1].trade_id);

    for report in inline {
        assert_eq!(report.venue_order_id, VenueOrderId::from("option"));
        assert_eq!(report.instrument_id, instrument);
        assert_eq!(report.client_order_id, None);
        assert_eq!(report.last_px, Price::from("2.405"));
        assert_eq!(report.last_qty, Quantity::from(1));
    }
}

#[rstest]
#[case::only_current([0, 0, 1], false, &[])]
#[case::booked_predecessor([1, 1, 2], true, &[])]
#[case::only_missing_middle([1, 2, 3], true, &["B"])]
#[case::both_predecessors([1, 2, 3], false, &["A", "B"])]
#[case::complete([1, 1, 1], true, &[])]
#[tokio::test]
async fn periodic_reports_read_only_missing_predecessor_fills(
    #[case] cumulative: [u32; 3],
    #[case] booked: bool,
    #[case] expected: &'static [&'static str],
    #[values(false, true)] worker: bool,
    #[values(false, true)] targeted: bool,
) {
    let row = move |id: &str| {
        let mut row = order_row(id);
        let (previous, next, qty) = match id {
            "A" => (None, Some("B"), cumulative[0]),
            "B" => (Some("A"), Some("C"), cumulative[1]),
            "C" => (Some("B"), None, cumulative[2]),
            _ => panic!("Unexpected order lookup {id}"),
        };
        row["order_class"] = json!("bracket");
        row["status"] = json!(if next.is_some() {
            "replaced"
        } else {
            "partially_filled"
        });
        row["qty"] = json!("4");
        row["filled_qty"] = json!(qty.to_string());
        row["replaces"] = json!(previous);
        row["replaced_by"] = json!(next);
        row
    };
    let (queries, mut requests) = mpsc::unbounded_channel();
    let (reads, mut details) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/orders", get(async move || Json(vec![row("C")])))
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                reads.send(id.clone()).unwrap();
                Json(row(&id))
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                let id = &q["order_id"];
                queries.send(id.clone()).unwrap();
                let fill = json!({"id":id, "order_id":id, "symbol":"SPY", "side":"buy", "qty":"1",
                "cum_qty":row(id)["filled_qty"], "price":"600",
                "transaction_time":"2026-11-27T15:30:01Z"});
                Json(json!([fill]))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    let (client, cache) = execution_client(origin);
    bind_replacement_chain(&client, &cache, booked);
    let instrument = InstrumentId::from("SPY.ALPACA");
    let cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        0.into(),
        true,
        Some(instrument),
        None,
        None,
        None,
        None,
    );

    if worker && !targeted && !expected.is_empty() {
        // Dropping a completed collection before its deadline check must not consume a trade
        let task = client.generate_order_status_reports_task(&cmd).unwrap();
        tokio::spawn(task.collection).await.unwrap();
        drop(task.finish);
        assert!(events.try_recv().is_err());
        let attempts: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
        assert_eq!(attempts, expected);
    }

    let reports = if targeted {
        let query = status_query(instrument, "LOCAL".into(), Some("C".into()));
        targeted_report(&client, &query, worker)
            .await
            .map(|report| report.into_iter().collect())
    } else if worker {
        collect(client.generate_order_status_reports_task(&cmd).unwrap()).await
    } else {
        client.generate_order_status_reports(&cmd).await
    }
    .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id, VenueOrderId::from("C"));
    let actual: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(actual, expected);
    if targeted {
        assert_eq!(details.try_recv().unwrap(), "C");
    }
    if booked && cumulative[2] == 1 {
        assert!(details.try_recv().is_err());
    }
    for &id in expected {
        let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = events.try_recv().unwrap() else {
            panic!("Expected a historical fill");
        };
        assert_eq!(fill.venue_order_id, VenueOrderId::from(id));
        assert_eq!(fill.client_order_id, Some("LOCAL".into()));
    }
    assert!(events.try_recv().is_err());
    server.abort();
}

#[rstest]
#[case::standalone("simple")]
#[case::bound_member("bracket")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn targeted_recovery_waits_for_an_accepted_result(#[case] class: &'static str) {
    let (reads, mut details) = mpsc::unbounded_channel();
    let (replies, mut pending) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                reads.send(id.clone()).unwrap();
                let mut row = order_row(&id);
                row["qty"] = json!("3");
                row["filled_qty"] = json!("1");
                row["order_class"] = json!(class);
                if id == "A" {
                    row["status"] = json!("replaced");
                    row["replaced_by"] = json!("B");
                } else {
                    assert_eq!(id, "B");
                    row["status"] = json!("partially_filled");
                    row["replaces"] = json!("A");
                }
                Json(row)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert_eq!(q["order_id"], "A");
                let (release, wait) = tokio::sync::oneshot::channel();
                replies.send(release).unwrap();
                let _ = wait.await;
                Json(json!([{"id":"fill","order_id":"A","symbol":"SPY","side":"buy",
                    "qty":"1","cum_qty":"1","price":"600","transaction_time":"2026-11-27T15:30:01Z"}]))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let local = ClientOrderId::from("LOCAL");
    let order = limit_order(client.account_id(), local, "A".into(), 3, false);
    let strategy = order.strategy_id();
    let instrument = order.instrument_id();
    cache
        .borrow_mut()
        .add_order(order, None, Some(client.client_id()), false)
        .unwrap();
    client.register_external_order(local, "A".into(), instrument, strategy, 0.into());
    let query = status_query(instrument, local, Some("A".into()));
    let caller = std::thread::current().id();
    let start = || {
        let task = client.generate_order_status_report_task(&query).unwrap();
        let worker = tokio::spawn(async move {
            assert_ne!(std::thread::current().id(), caller);
            task.collection.await;
        });
        (worker, task.finish)
    };
    let deadline = Duration::from_secs(3);

    // Cancel after the replacement is known but while its predecessor fill is still in flight
    let (worker, finish) = start();
    let reply = timeout(deadline, pending.recv()).await.unwrap().unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    drop(reply);
    assert!(finish().is_err());
    assert!(events.try_recv().is_err());

    for discard in [true, false] {
        let (worker, finish) = start();
        timeout(deadline, pending.recv())
            .await
            .unwrap()
            .unwrap()
            .send(())
            .unwrap();
        timeout(deadline, worker).await.unwrap().unwrap();
        assert!(events.try_recv().is_err());
        if discard {
            drop(finish);
            continue;
        }
        let report = finish().unwrap().unwrap();
        assert_eq!(report.venue_order_id, VenueOrderId::from("B"));
        assert_eq!(report.client_order_id, Some(local));
    }
    let lookups: Vec<_> = std::iter::from_fn(|| details.try_recv().ok()).collect();
    assert_eq!(lookups, ["A", "B", "A", "B", "A", "B"]);
    assert!(matches!(
        events.try_recv().unwrap(),
        ExecutionEvent::Order(OrderEventAny::Updated(event))
            if event.venue_order_id == Some("B".into())
    ));
    assert!(matches!(
        events.try_recv().unwrap(),
        ExecutionEvent::Report(ExecutionReport::Fill(fill))
            if fill.venue_order_id.as_str() == "A" && fill.client_order_id == Some(local)
    ));
    assert!(events.try_recv().is_err());
    server.abort();
}

fn notional_row(id: &str, status: &str, filled_qty: &str, created_at: &str) -> serde_json::Value {
    json!({
        "id":id, "client_order_id":format!("manual-{id}"), "symbol":"SPY",
        "asset_class":"us_equity", "order_class":"simple", "type":"market",
        "side":"buy", "time_in_force":"day", "status":status, "qty":null,
        "notional":"100", "filled_qty":filled_qty, "created_at":created_at,
    })
}

#[rstest]
#[tokio::test]
async fn notional_query_recovers_executions_by_uuid_before_emitting_the_order(
    #[values(false, true)] worker: bool,
) {
    const TIME: &str = "2026-11-27T15:30:00Z";
    let reads = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reads);
    let app = Router::new()
        .route(
            "/v2/orders/cash",
            get(|| async { Json(notional_row("cash", "filled", "0.2", TIME)) }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let request = counter.fetch_add(1, Ordering::Relaxed);
                async move {
                    assert_eq!(
                        q.get("order_id").map(String::as_str),
                        (request > 0).then_some("cash")
                    );
                    Json(json!([{
                        "id":"activity", "order_id":"cash", "symbol":"SPY", "side":"buy",
                        "qty":"0.2", "cum_qty":"0.2", "price":"500", "transaction_time":TIME,
                    }]))
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let instrument = InstrumentId::from("SPY.ALPACA");
    let venue = VenueOrderId::from("cash");
    let sweep = fill_query(Some(instrument), None);
    let fills = if worker {
        collect(client.generate_fill_reports_task(&sweep).unwrap()).await
    } else {
        client.generate_fill_reports(sweep).await
    };
    assert!(fills.unwrap().is_empty());
    client
        .query_order(QueryOrder::new(
            TraderId::from("TEST-001"),
            None,
            StrategyId::from("TEST-001"),
            instrument,
            ClientOrderId::from("manual-cash"),
            Some(venue),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    let event = timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(event, ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills))
        if order.venue_order_id == venue && fills.len() == 1
        && fills[0].venue_order_id == venue && fills[0].last_qty == order.quantity)
    );
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    assert!(events.try_recv().is_err());
    server.abort();
}

#[rstest]
#[case::accepted("accepted", "0", true)]
#[case::partial("partially_filled", "0.05", true)]
#[case::canceled("canceled", "0.05", false)]
#[tokio::test]
async fn startup_requires_share_quantity_for_claimed_active_orders(
    #[case] status: &str,
    #[case] filled: &str,
    #[case] active: bool,
) {
    let row = notional_row(
        "manual",
        status,
        filled,
        &jiff::Timestamp::now().to_string(),
    );
    let app = Router::new()
        .route(
            "/v2/orders",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                Json(if q["status"] == "open" {
                    vec![]
                } else {
                    vec![row.clone()]
                })
            }),
        )
        .fallback(|| async { Json(json!([])) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, cache) =
        execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let spy = InstrumentId::from("SPY.ALPACA");
    let (tx, _events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    client.start().unwrap();
    client
        .generate_startup_mass_status(Some(5), &[])
        .await
        .unwrap();
    cache
        .borrow_mut()
        .set_external_order_claims("OWNER-001".into(), &[spy])
        .unwrap();
    client
        .generate_startup_mass_status(Some(5), &["QQQ.ALPACA".into()])
        .await
        .unwrap();
    let result = client.generate_startup_mass_status(Some(5), &[spy]).await;
    if active {
        let message = result.unwrap_err().to_string();
        assert!(
            message.contains("unknown share quantity")
                && message.contains("manual")
                && message.contains("SPY.ALPACA"),
            "{message}"
        );
    } else {
        assert!(!result.unwrap().unwrap().reports_complete());
    }
    server.abort();
}

#[rstest]
#[case::working("new", "0", false)]
#[case::partial("partially_filled", "0.05", true)]
#[case::canceled_after_partial("canceled", "0.05", true)]
#[case::activity_ahead_of_order("new", "0", true)]
#[tokio::test]
async fn shared_account_isolates_notional_orders_with_unknown_share_totals(
    #[case] status: &'static str,
    #[case] filled_qty: &'static str,
    #[case] has_activity: bool,
) {
    const UNRESOLVED: &str = "b202be39-b1c3-47f8-a03f-4a0878a2ac1b";
    let now = jiff::Timestamp::now().to_string();
    let mut filled = notional_row("filled", "filled", "0.166666666", &now);
    filled["filled_avg_price"] = json!("600");
    let unresolved = notional_row(UNRESOLVED, status, filled_qty, &now);
    let detail = unresolved.clone();
    let activity = |id: &str, order: &str, qty: &str, cumulative: &str, price: &str| {
        json!({
            "id":id, "order_id":order, "symbol":"SPY", "side":"buy",
            "qty":qty, "cum_qty":cumulative, "price":price, "transaction_time":now,
        })
    };
    let mut fills = vec![
        activity("first", "filled", "0.1", "0.1", "599.99"),
        activity("second", "filled", "0.066666666", "0.166666666", "600.015"),
    ];
    if has_activity {
        fills.push(activity("partial", UNRESOLVED, "0.05", "0.05", "600"));
    }
    let position = if has_activity {
        "0.216666666"
    } else {
        "0.166666666"
    };
    let positions = json!([{
        "symbol":"SPY", "asset_class":"us_equity", "qty":position,
        "side":"long", "avg_entry_price":"600",
    }]);
    let app = Router::new()
        .route(
            "/v2/orders",
            get(move |Query(query): Query<HashMap<String, String>>| {
                let mut rows = vec![order_row("ordinary")];
                if query["status"] != "open" {
                    rows.push(filled.clone());
                }
                if status != "canceled" || query["status"] != "open" {
                    rows.push(unresolved.clone());
                }
                async move { Json(rows) }
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(move |Path(id): Path<String>| async move {
                assert_eq!(id, UNRESOLVED);
                Json(detail)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move || async move { Json(fills) }),
        )
        .route("/v2/positions", get(move || async move { Json(positions) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mass = client
        .generate_mass_status(Some(60))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mass.reports_complete(), !has_activity);
    let orders = mass.order_reports();
    assert_eq!(orders.len(), 2);
    assert_eq!(
        orders[&VenueOrderId::from("ordinary")].quantity,
        Quantity::from(1)
    );
    let venue = VenueOrderId::from("filled");
    let report = &orders[&venue];
    assert_eq!(report.order_status, OrderStatus::Filled);
    assert_eq!(report.quantity, Quantity::from("0.166666666"));
    assert_eq!(report.filled_qty, report.quantity);
    assert_eq!(
        report.client_order_id,
        Some(ClientOrderId::from("manual-filled"))
    );
    let fills = mass.fill_reports();
    assert_eq!(fills.len(), 1);
    let executions = &fills[&venue];
    assert_eq!(executions.len(), 2);
    assert_ne!(executions[0].trade_id, executions[1].trade_id);
    assert_eq!(executions[0].last_qty, Quantity::from("0.1"));
    assert_eq!(executions[0].last_px, Price::from("599.99"));
    assert_eq!(executions[1].last_qty, Quantity::from("0.066666666"));
    assert_eq!(executions[1].last_px, Price::from("600.015"));
    let instrument = InstrumentId::from("SPY.ALPACA");
    assert_eq!(
        mass.position_reports()[&instrument][0].quantity,
        Quantity::from(position)
    );

    let query = GenerateOrderStatusReport::new(
        UUID4::new(),
        0.into(),
        Some(instrument),
        None,
        Some(VenueOrderId::from(UNRESOLVED)),
        None,
        None,
    );
    let error = client
        .generate_order_status_report(&query)
        .await
        .unwrap_err();
    assert!(error.to_string().contains(UNRESOLVED));
    server.abort();
}

#[tokio::test]
async fn startup_resolves_a_combo_reference_before_matching_leg_fills() {
    let mut fixture: serde_json::Value =
        serde_json::from_str(include_str!("../test_data/mleg_order_reference.json")).unwrap();
    let orders = [fixture["listed"].take(), order_row("working")];
    let detail = fixture["detail"].take();
    let fills = fixture["fills"].take();
    let (tx, mut lookups) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/orders", get(move || async { Json(orders) }))
        .route(
            "/v2/orders/{id}",
            get(move |Path(id): Path<String>| {
                tx.send(id).unwrap();
                async move { Json(detail) }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move || async { Json(fills) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));

    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let mass = client
        .generate_startup_mass_status(None, &[])
        .await
        .unwrap()
        .unwrap();

    assert_eq!(lookups.try_recv().unwrap(), "combo");
    assert!(lookups.try_recv().is_err());

    // The closed spread is unclaimed, so its legs must not become standalone fills
    assert_eq!(mass.order_reports().len(), 1);
    assert_eq!(
        mass.order_reports()[&VenueOrderId::from("working")].order_status,
        OrderStatus::Accepted
    );
    assert!(mass.fill_reports().is_empty());
    server.abort();
}

#[rstest]
#[case::flat("flat", true)]
#[case::nested("nested", true)]
#[case::order_detail("detail", true)]
#[case::outside_window("flat", false)]
#[tokio::test]
async fn startup_marks_omitted_combo_leg_fills_incomplete(
    #[case] shape: &'static str,
    #[case] in_window: bool,
) {
    let now = jiff::Timestamp::now();
    let timestamp = now.to_string();
    let combo_time = if in_window {
        timestamp.clone()
    } else {
        now.checked_sub(jiff::SignedDuration::from_secs(120))
            .unwrap()
            .to_string()
    };
    let leg = json!({
        "id":"leg","client_order_id":"external-leg","symbol":"SPY261218C00650000",
        "asset_class":"us_option","order_class":"mleg","side":"buy","time_in_force":"day",
        "status":"filled","qty":"1","filled_qty":"1","created_at":combo_time
    });
    let parent = json!({
        "id":"combo","client_order_id":"external-combo","order_class":"mleg",
        "type":"limit","time_in_force":"day","status":"filled","qty":"1","filled_qty":"1",
        "created_at":combo_time,"legs":(shape == "nested").then(|| vec![leg.clone()])
    });
    let mut filled = order_row("filled");
    filled["status"] = json!("filled");
    filled["filled_qty"] = json!("1");
    filled["created_at"] = json!(timestamp);

    let detail = leg.clone();
    let app = Router::new()
        .route("/v2/orders", get(move |Query(query): Query<HashMap<String, String>>| {
            let rows = if query["status"] == "open" {
                vec![order_row("working")]
            } else {
                vec![filled.clone(), if shape == "flat" { leg.clone() } else { parent.clone() }]
            };
            async move { Json(rows) }
        }))
        .route("/v2/orders/{id}", get(move |Path(id): Path<String>| {
            assert_eq!(id, "leg");
            assert_eq!(shape, "detail");
            let row = detail.clone();
            async move { Json(row) }
        }))
        .route("/v2/account/activities/FILL", get(move || {
            let rows = json!([
                {"id":"stock-fill","order_id":"filled","symbol":"SPY","qty":"1","side":"buy",
                 "cum_qty":"1","price":"600.00","transaction_time":timestamp},
                {"id":"combo-fill","order_id":"leg","symbol":"SPY261218C00650000","qty":"1",
                 "side":"buy","cum_qty":"1","price":"1.00","transaction_time":combo_time}
            ]);
            async move { Json(rows) }
        }))
        .route("/v2/positions", get(|| async {
            Json(json!([{"symbol":"SPY","asset_class":"us_equity","qty":"1","side":"long","avg_entry_price":"600.00"}]))
        }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (client, _) = execution_client(origin);
    let mass = client.generate_mass_status(Some(1)).await.unwrap().unwrap();
    assert_eq!(mass.reports_complete(), !in_window);
    assert_eq!(mass.order_reports().len(), 2);
    assert_eq!(
        mass.order_reports()[&VenueOrderId::from("working")].order_status,
        OrderStatus::Accepted
    );
    assert_eq!(mass.fill_reports().len(), 1);
    assert_eq!(mass.fill_reports()[&VenueOrderId::from("filled")].len(), 1);
    let positions = &mass.position_reports()[&InstrumentId::from("SPY.ALPACA")];
    assert_eq!(positions[0].quantity, Quantity::from(1));

    let stock = client
        .generate_startup_mass_status(Some(1), &["SPY.ALPACA".into()])
        .await
        .unwrap()
        .unwrap();
    assert!(stock.reports_complete());
    assert_eq!(stock.fill_reports().len(), 1);
    let contract = client
        .generate_startup_mass_status(Some(1), &["SPY261218C00650000.ALPACA".into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(contract.reports_complete(), !in_window);
    assert!(contract.order_reports().is_empty());
    assert!(contract.fill_reports().is_empty());
    assert!(contract.position_reports().is_empty());
    server.abort();
}

#[rstest]
#[case::missing(StatusCode::NOT_FOUND)]
#[case::proposed(StatusCode::OK)]
#[tokio::test]
async fn targeted_report_keeps_pending_original(
    #[case] status: StatusCode,
    #[values(false, true)] worker: bool,
) {
    let mut original = order_row("original");
    original["status"] = json!("pending_replace");
    original["replaced_by"] = json!("successor");
    let mut successor = order_row("successor");
    successor["replaces"] = json!("original");
    successor["status"] = json!("pending_new");
    let app = Router::new()
        .route("/v2/orders/original", get(async move || Json(original)))
        .route(
            "/v2/orders/successor",
            get(async move || (status, Json(successor))),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let instrument = InstrumentId::from("SPY.ALPACA");
    let venue = VenueOrderId::from("original");
    let local = ClientOrderId::from("LOCAL");
    bind_order(&client, &cache, instrument, venue, local);
    let query = status_query(instrument, local, Some(venue));
    let report = targeted_report(&client, &query, worker)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.venue_order_id, venue);
    assert_eq!(report.order_status, OrderStatus::PendingUpdate);
    server.abort();
}

#[rstest]
#[case::missing_link(false, "original")]
#[case::pending_successor(true, "successor")]
#[tokio::test]
async fn replaced_order_without_current_status_is_inconclusive(
    #[case] linked: bool,
    #[case] unresolved: &str,
    #[values(false, true)] worker: bool,
) {
    let mut original = order_row("original");
    original["status"] = json!("replaced");
    if linked {
        original["replaced_by"] = json!("successor");
    }
    let mut successor = order_row("successor");
    successor["replaces"] = json!("original");
    successor["status"] = json!("pending_new");
    let app = Router::new()
        .route("/v2/orders/original", get(|| async move { Json(original) }))
        .route(
            "/v2/orders/successor",
            get(|| async move { Json(successor) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (client, cache) = execution_client(origin);
    let instrument = InstrumentId::from("SPY.ALPACA");
    let venue = VenueOrderId::from("original");
    let local = ClientOrderId::from("LOCAL");
    bind_order(&client, &cache, instrument, venue, local);
    let query = status_query(instrument, local, Some(venue));
    let error = targeted_report(&client, &query, worker).await.unwrap_err();
    assert!(error.to_string().contains(unresolved));
    server.abort();
}

#[tokio::test]
async fn bound_fills_and_position_errors_match_inline_reports() {
    let (lookups, mut requests) = mpsc::unbounded_channel();
    let app = Router::new()
        .route("/v2/orders/venue", get(async move || {
            lookups.send(()).unwrap();
            Json(order_row("venue"))
        }))
        .route("/v2/account/activities/FILL", get(|Query(query): Query<HashMap<String, String>>| async move {
            assert_eq!(query["order_id"], "venue");
            Json(vec![json!({"id":"fill","order_id":"venue","symbol":"SPY","qty":"1",
                "side":"buy","cum_qty":"1","price":"600","transaction_time":"2026-11-27T15:30:00Z"})])
        }))
        .route("/v2/positions", get(|| async {
            Json(vec![json!({"symbol":"SPY","asset_class":"us_equity","qty":"1","side":"unknown","avg_entry_price":"600"})])
        }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (client, cache) = execution_client(origin);
    let instrument = InstrumentId::from("SPY.ALPACA");
    let venue = VenueOrderId::from("venue");
    let local = ClientOrderId::from("LOCAL");
    let cmd = fill_query(Some(instrument), Some(venue));
    let unbound = client.generate_fill_reports_task(&cmd).unwrap();

    tokio::spawn(unbound.collection).await.unwrap();
    requests.try_recv().unwrap();
    bind_order(&client, &cache, instrument, venue, local);
    let late_binding = (unbound.finish)().unwrap();
    let worker = collect(client.generate_fill_reports_task(&cmd).unwrap())
        .await
        .unwrap();
    let inline = client.generate_fill_reports(cmd).await.unwrap();
    assert!(requests.try_recv().is_err());
    assert_eq!(inline.len(), 1);
    assert_eq!(inline[0].client_order_id, Some(local));

    assert_same_fills(late_binding, &inline);
    assert_same_fills(worker, &inline);

    let cmd = GeneratePositionStatusReports::new(
        UUID4::new(),
        0.into(),
        Some(instrument),
        None,
        None,
        None,
        None,
    );
    let worker = collect(client.generate_position_status_reports_task(&cmd).unwrap())
        .await
        .unwrap_err();
    let inline = client
        .generate_position_status_reports(&cmd)
        .await
        .unwrap_err();
    assert!(worker.to_string().contains("Unknown Alpaca position side"));
    assert_eq!(worker.to_string(), inline.to_string());
    server.abort();
}

#[rstest]
#[case::uuid("wrong-uuid", false)]
#[case::instrument("wrong-instrument", false)]
#[case::backlink("wrong-backlink", false)]
#[case::forward_id("wrong-forward-id", false)]
#[case::successor_instrument("wrong-successor-instrument", false)]
#[case::successor_side("wrong-side", false)]
#[case::registered_owner("wrong-owner", false)]
#[case::foreign_predecessor("foreign-predecessor", false)]
#[case::unrelated_hint("unrelated-hint", false)]
#[case::cycle("cycle", false)]
#[case::missing_successor("missing-successor", false)]
#[case::bound_uuid_with_bad_echo("bound", true)]
#[case::valid_chain("chain", true)]
#[case::known_chain_hint("chain-hint", true)]
#[case::venue_only_chain("venue-only", true)]
#[tokio::test]
async fn targeted_order_checks_identity_before_applying_a_replacement(
    #[case] scenario: &'static str,
    #[case] valid: bool,
    #[values(false, true)] worker: bool,
) {
    let app = Router::new().route(
        "/v2/orders/{id}",
        get(move |Path(id): Path<String>| async move {
            let mut row = order_row(&id);
            if scenario == "missing-successor" && id == "end" {
                return (axum::http::StatusCode::NOT_FOUND, Json(row));
            }
            match id.as_str() {
                "start" => {
                    row["client_order_id"] = json!("   ");
                    if scenario == "foreign-predecessor" {
                        row["replaces"] = json!("foreign");
                    }
                    if scenario != "bound" {
                        row["replaced_by"] = json!("middle");
                        row["status"] = json!("replaced");
                    }
                    if scenario == "wrong-uuid" {
                        row["id"] = json!("stray");
                    }
                    if scenario == "wrong-instrument" {
                        row["symbol"] = json!("QQQ");
                    }
                }
                "middle" => {
                    row["replaces"] = json!(if scenario == "wrong-backlink" {
                        "stray"
                    } else {
                        "start"
                    });
                    row["replaced_by"] = json!(if scenario == "cycle" { "middle" } else { "end" });
                    row["status"] = json!("replaced");
                }
                "end" => {
                    row["replaces"] = json!("middle");
                    if scenario == "wrong-forward-id" {
                        row["id"] = json!("other");
                    }
                    if scenario == "wrong-successor-instrument" {
                        row["symbol"] = json!("QQQ");
                    }
                    if scenario == "wrong-side" {
                        row["side"] = json!("sell");
                    }
                }
                _ => panic!("unexpected order URL"),
            }
            (axum::http::StatusCode::OK, Json(row))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let instrument = InstrumentId::from("SPY.ALPACA");
    let original = VenueOrderId::from("start");
    let local = ClientOrderId::from("LOCAL");
    bind_order(&client, &cache, instrument, original, local);
    if matches!(scenario, "wrong-owner" | "foreign-predecessor") {
        bind_order(
            &client,
            &cache,
            instrument,
            VenueOrderId::from(if scenario == "wrong-owner" {
                "end"
            } else {
                "foreign"
            }),
            ClientOrderId::from("OTHER"),
        );
    }
    let hint = match scenario {
        "chain-hint" => VenueOrderId::from("end"),
        "unrelated-hint" => VenueOrderId::from("unrelated"),
        _ => original,
    };
    let query = GenerateOrderStatusReport::new(
        UUID4::new(),
        0.into(),
        Some(instrument),
        (scenario != "venue-only").then_some(local),
        Some(hint),
        None,
        None,
    );
    let result = targeted_report(&client, &query, worker).await;
    if valid {
        let report = result.unwrap().unwrap();
        assert_eq!(report.client_order_id, Some(local));
        assert_eq!(
            report.venue_order_id.as_str(),
            if scenario == "bound" { "start" } else { "end" }
        );
    } else {
        assert!(result.is_err(), "unexpected report {result:?}");
        assert_eq!(
            cache.borrow().order(&local).unwrap().venue_order_id(),
            Some(original)
        );
    }
    server.abort();
}

#[rstest]
#[case::no_order("missing")]
#[case::matching_echo("LOCAL")]
#[case::wrong_echo("DIFFERENT")]
#[tokio::test]
async fn client_id_lookup_distinguishes_absence_from_wrong_owner(#[case] echo: &'static str) {
    let app = Router::new().route(
        "/v2/orders:by_client_order_id",
        get(move || async move {
            let mut order = order_row("broker");
            order["client_order_id"] = json!(echo);
            let status = if echo == "missing" {
                axum::http::StatusCode::NOT_FOUND
            } else {
                axum::http::StatusCode::OK
            };
            (status, Json(order))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, _) = execution_client(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let local = ClientOrderId::from("LOCAL");
    let query =
        GenerateOrderStatusReport::new(UUID4::new(), 0.into(), None, Some(local), None, None, None);
    let result = client.generate_order_status_report(&query).await;
    match echo {
        "missing" => assert!(result.unwrap().is_none()),
        "LOCAL" => assert_eq!(result.unwrap().unwrap().client_order_id, Some(local)),
        _ => assert!(result.is_err()),
    }
    server.abort();
}

#[rstest]
#[case::forward_lookup("valid")]
#[case::complete_snapshot("all")]
#[case::broken_link("broken")]
#[case::wrong_side("sell")]
#[case::pending("pending_new")]
#[case::missing_tip("replaced")]
#[case::conflicting_owner("conflict")]
#[tokio::test]
async fn startup_validates_replacements_before_binding_any_uuid(#[case] scenario: &'static str) {
    let mut first = order_row("A");
    first["status"] = json!("replaced");
    first["replaced_by"] = json!("B");
    let mut middle = order_row("B");
    middle["replaces"] = json!("A");
    middle["status"] = json!("replaced");
    middle["replaced_by"] = json!("C");
    let mut current = order_row("C");
    current["replaces"] = json!("B");

    match scenario {
        "broken" => current["replaces"] = json!("unrelated"),
        "sell" => current["side"] = json!("sell"),
        "pending_new" | "replaced" => current["status"] = json!(scenario),
        "conflict" => current["client_order_id"] = json!("OTHER"),
        _ => {}
    }
    let history = if scenario == "all" {
        json!([middle, first])
    } else {
        json!([])
    };
    let (tx, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                Json(if q["status"] == "open" {
                    json!([current])
                } else {
                    history
                })
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(move |Path(id): Path<String>| async move {
                tx.send(id.clone()).unwrap();
                Json(match id.as_str() {
                    "A" => first,
                    "B" => middle,
                    _ => order_row(&id),
                })
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (sender, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(sender);
    let (client, cache) = execution_client(format!("http://{}", listener.local_addr().unwrap()));

    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let mut equity = equity_aapl();
    equity.id = "SPY.ALPACA".into();
    let instrument = equity.id;
    cache.borrow_mut().add_instrument(equity.into()).unwrap();
    let local = ClientOrderId::from("LOCAL");
    bind_order(&client, &cache, instrument, "A".into(), local);

    if scenario == "conflict" {
        bind_order(
            &client,
            &cache,
            instrument,
            "FOREIGN".into(),
            "OTHER".into(),
        );
    }
    let result = client.generate_mass_status(Some(5)).await;

    if matches!(scenario, "valid" | "all") {
        let mass = result.unwrap().unwrap();
        assert!(mass.reports_complete());
        assert_eq!(mass.order_reports().len(), 1);
        assert_eq!(
            mass.order_reports()[&VenueOrderId::from("C")].client_order_id,
            Some(local)
        );

        for id in ["B", "C"] {
            let ExecutionEvent::Order(OrderEventAny::Updated(update)) = events.try_recv().unwrap()
            else {
                panic!("Expected a verified replacement");
            };
            assert_eq!(update.client_order_id, local);
            assert_eq!(update.venue_order_id, Some(id.into()));
        }

        if scenario == "valid" {
            assert_eq!(reads.try_recv().unwrap(), "A");
            assert_eq!(reads.try_recv().unwrap(), "B");
        }

        let replay = client.generate_mass_status(Some(5)).await.unwrap().unwrap();
        assert_eq!(replay.order_reports().len(), 1);
        assert!(reads.try_recv().is_err());
    } else {
        assert!(result.is_err());
    }
    assert!(events.try_recv().is_err());
    server.abort();
}
