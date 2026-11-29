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
    collections::HashMap,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use axum::{Json, Router, extract::Query, routing::get};
use nautilus_alpaca::{
    common::ALPACA_VENUE, config::AlpacaExecutionClientConfig, execution::AlpacaExecutionClient,
};
use nautilus_common::{
    cache::Cache, clients::ExecutionClient, messages::execution::GenerateOrderStatusReports,
};
use nautilus_core::UUID4;
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, AvgPxReconciliation, OmsType, OrderStatus},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TraderId, VenueOrderId},
    types::{Price, Quantity},
};
use rstest::rstest;
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use url::Url;

fn execution_client(origin: String) -> AlpacaExecutionClient {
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
        Rc::new(RefCell::new(Cache::default())),
    );
    AlpacaExecutionClient::new(core, &config).unwrap()
}

#[tokio::test]
async fn startup_retains_old_working_orders_and_resolves_fill_only_orders() {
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
            "id": "old-filled", "client_order_id": "external-filled", "symbol": "QQQ",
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
                        "transaction_time": "2026-11-18T17:30:00Z",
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
    let client = execution_client(origin);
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
    let fills = mass.fill_reports();
    let known = &fills[&VenueOrderId::from("old-filled")];
    assert_eq!(known.len(), 1);
    assert_eq!(
        known[0].client_order_id,
        Some(ClientOrderId::from("external-filled"))
    );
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
#[case::working_only(true)]
#[case::full_history(false)]
#[tokio::test]
async fn periodic_checks_keep_working_orders_and_filter_terminals_by_update(
    #[case] open_only: bool,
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
    let reports = execution_client(origin)
        .generate_order_status_reports(&command)
        .await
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
