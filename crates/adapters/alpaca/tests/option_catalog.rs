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

//! Option discovery and instrument definitions across Trading API pages.

use std::{collections::BTreeMap, process::Command, time::Duration};

use axum::{Json, Router, extract::Query, http::StatusCode, routing::get};
use jiff::Timestamp;
use nautilus_alpaca::{
    common::ALPACA, config::AlpacaDataClientConfig, data::AlpacaDataClient, request_option_catalog,
};
use nautilus_common::{
    clients::DataClient,
    live::runner::set_data_event_sender,
    messages::{
        DataEvent,
        data::{DataResponse, RequestInstrument, RequestInstruments},
    },
};
use nautilus_core::{UUID4, datetime::iso8601_to_unix_nanos};
use nautilus_model::{data::Data, identifiers::InstrumentId, instruments::Instrument};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};
use url::Url;

fn contract(root: &str) -> Value {
    dated_contract(root, "2026-12-16")
}

fn dated_contract(root: &str, expiry: &str) -> Value {
    let yymmdd = expiry[2..].replace('-', "");
    json!({
        "symbol": format!("{root}{yymmdd}C07350000"),
        "underlying_symbol": "SPX",
        "root_symbol": root,
        "expiration_date": expiry,
        "type": "call",
        "style": "european",
        "strike_price": "7350",
        "status": "active",
        "tradable": true,
        "size": "100",
        "multiplier": "100",
        "deliverables": [{
            "type": "cash",
            "symbol": "USD",
            "allocation_percentage": "100",
            "settlement_method": "CADF",
            "delayed_settlement": false
        }]
    })
}

#[rstest]
#[case::later_page(true, false, "Loading Alpaca option contracts")]
#[case::bounded(true, true, "Loading Alpaca option contracts")]
#[case::calendar(false, false, "Loading Alpaca trading calendar")]
#[tokio::test]
async fn incomplete_chain_retains_verified_contracts_and_first_error(
    #[case] fail_page: bool,
    #[case] bounded: bool,
    #[case] reason: &str,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaDataClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http_trading(format!("http://{}", listener.local_addr().unwrap()))
        .build();
    let app = Router::new()
        .route(
            "/v2/options/contracts",
            get(
                move |Query(params): Query<BTreeMap<String, String>>| async move {
                    if params.contains_key("page_token") {
                        return Err(StatusCode::SERVICE_UNAVAILABLE);
                    }
                    Ok(Json(json!({
                        "option_contracts": [contract("SPXW"), contract("SPXO")],
                        "next_page_token": fail_page.then_some("next")
                    })))
                },
            ),
        )
        .route(
            "/v2/calendar",
            get(async || StatusCode::SERVICE_UNAVAILABLE),
        );
    tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_data_event_sender(tx);
    let client = AlpacaDataClient::new("ALPACA".into(), &config).unwrap();
    let id = UUID4::new();
    let params = serde_json::from_value(json!({"option_underlying": "SPX"})).unwrap();
    client
        .request_instruments(RequestInstruments::new(
            bounded.then_some(Timestamp::UNIX_EPOCH),
            None,
            None,
            Some(*ALPACA),
            id,
            0.into(),
            Some(params),
        ))
        .unwrap();

    // SPXO settles in the morning and needs no calendar close
    let expected = InstrumentId::from("SPXO261216C07350000.ALPACA");
    let wait = Duration::from_secs(5);
    if !bounded {
        let Some(DataEvent::Data(Data::Instrument(row))) =
            timeout(wait, events.recv()).await.unwrap()
        else {
            panic!("expected current definition");
        };
        assert_eq!(row.id(), expected);
    }
    let Some(DataEvent::RequestFailed(failure)) = timeout(wait, events.recv()).await.unwrap()
    else {
        panic!("expected failed chain request");
    };
    assert_eq!(failure.request_id, id);
    assert!(failure.reason.contains(reason), "{}", failure.reason);
    let Some(DataResponse::Instruments(response)) = failure.response else {
        panic!("expected partial chain");
    };
    assert_eq!(response.correlation_id, id);
    assert_eq!(response.start.is_some(), bounded);
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].id(), expected);
    assert!(events.try_recv().is_err());

    if fail_page {
        let error = request_option_catalog(&config, "SPX", None, None, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(reason));
    }
}

#[rstest]
#[tokio::test]
async fn shutdown_returns_only_verified_contracts_without_publication(
    #[values(false, true)] waiting_for_calendar: bool,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaDataClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http_trading(format!("http://{}", listener.local_addr().unwrap()))
        .build();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().fallback(get(move |uri: axum::http::Uri| {
        let tx = tx.clone();
        async move {
            if uri.path() == "/v2/options/contracts/SPXW261127C07350000" {
                return Json(dated_contract("SPXW", "2026-11-27"));
            }
            if uri.path() == "/v2/calendar" && uri.query().unwrap().contains("end=2026-11-27") {
                return Json(json!([{"date":"2026-11-27","close":"13:00"}]));
            }
            tx.send(uri.clone()).unwrap();
            if uri.path() == "/v2/calendar" || uri.query().unwrap().contains("page_token") {
                return std::future::pending().await;
            }
            Json(json!({
                "option_contracts": [
                    contract("SPXW"), contract("SPXO"), dated_contract("SPXW", "2026-11-27")
                ],
                "next_page_token": (!waiting_for_calendar).then_some("next")
            }))
        }
    }));
    tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_data_event_sender(tx);
    let mut client = AlpacaDataClient::new("ALPACA".into(), &config).unwrap();
    let wait = Duration::from_secs(5);
    let cached = InstrumentId::from("SPXW261127C07350000.ALPACA");
    client
        .request_instrument(RequestInstrument::new(
            cached,
            Some(Timestamp::UNIX_EPOCH),
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();
    assert!(matches!(
        timeout(wait, events.recv()).await.unwrap(),
        Some(DataEvent::Response(DataResponse::Instrument(_)))
    ));

    let id = UUID4::new();
    let params = serde_json::from_value(json!({"option_underlying":"SPX"})).unwrap();
    client
        .request_instruments(RequestInstruments::new(
            None,
            None,
            None,
            Some(*ALPACA),
            id,
            0.into(),
            Some(params),
        ))
        .unwrap();
    for path in [
        "/v2/options/contracts",
        if waiting_for_calendar {
            "/v2/calendar"
        } else {
            "/v2/options/contracts"
        },
    ] {
        assert_eq!(
            timeout(wait, requests.recv())
                .await
                .unwrap()
                .unwrap()
                .path(),
            path
        );
    }
    timeout(wait, client.disconnect()).await.unwrap().unwrap();
    let DataEvent::RequestFailed(failure) = events.try_recv().unwrap() else {
        panic!("expected a single failure without live definitions");
    };
    assert_eq!(failure.request_id, id);
    assert!(
        failure.reason.contains("Alpaca data client stopped"),
        "{}",
        failure.reason
    );
    let Some(DataResponse::Instruments(response)) = failure.response else {
        panic!("expected the AM contract and the cached PM contract");
    };
    assert_eq!(response.correlation_id, id);
    assert_eq!(response.data.len(), 2);
    assert_eq!(response.data[1].id(), cached);
    assert_eq!(
        response.data[0].id(),
        InstrumentId::from("SPXO261216C07350000.ALPACA")
    );
    assert!(events.try_recv().is_err());
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn spxw_chain_and_single_contract_share_calendar_closes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaDataClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http_trading(format!("http://{}", listener.local_addr().unwrap()))
        .build();
    let (tx, mut calendars) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/options/contracts",
            get(async |Query(params): Query<BTreeMap<String, String>>| {
                if params.contains_key("page_token") {
                    // An AM series in another year should not extend the calendar lookup.
                    Json(json!({
                        "option_contracts": [contract("SPXW"), dated_contract("SPXO", "2027-01-15")]
                    }))
                } else {
                    Json(json!({
                        "option_contracts": [dated_contract("SPXW", "2026-11-27")],
                        "next_page_token": "2"
                    }))
                }
            }),
        )
        .route(
            "/v2/options/contracts/SPXW261127C07350000",
            get(async || Json(dated_contract("SPXW", "2026-11-27"))),
        )
        .route(
            "/v2/calendar",
            get(move |Query(params): Query<BTreeMap<String, String>>| {
                tx.send(params).unwrap();
                async {
                    Json(json!([
                        {"date": "2026-11-27", "open": "09:30", "close": "13:00"},
                        {"date": "2026-12-16", "open": "09:30", "close": "16:00"}
                    ]))
                }
            }),
        );
    tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_data_event_sender(tx);
    let client = AlpacaDataClient::new("ALPACA".into(), &config).unwrap();
    let params = serde_json::from_value(json!({"option_underlying": "SPX"})).unwrap();
    let start = Some(Timestamp::UNIX_EPOCH);
    client
        .request_instruments(RequestInstruments::new(
            start,
            None,
            None,
            Some(*ALPACA),
            UUID4::new(),
            0.into(),
            Some(params),
        ))
        .unwrap();
    let wait = Duration::from_secs(5);
    let Some(DataEvent::Response(DataResponse::Instruments(chain))) =
        timeout(wait, events.recv()).await.unwrap()
    else {
        panic!("expected SPX chain");
    };
    let early = iso8601_to_unix_nanos("2026-11-27T18:00:00Z").unwrap();
    let pm = iso8601_to_unix_nanos("2026-12-16T21:00:00Z").unwrap();
    let am = iso8601_to_unix_nanos("2027-01-15T14:30:00Z").unwrap();
    assert_eq!(chain.data.len(), 3);
    assert_eq!(chain.data[0].expiration_ns(), Some(early));
    assert_eq!(chain.data[1].expiration_ns(), Some(pm));
    assert_eq!(chain.data[2].expiration_ns(), Some(am));

    client
        .request_instrument(RequestInstrument::new(
            InstrumentId::from("SPXW261127C07350000.ALPACA"),
            start,
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();
    let Some(DataEvent::Response(DataResponse::Instrument(single))) =
        timeout(wait, events.recv()).await.unwrap()
    else {
        panic!("expected SPXW contract");
    };
    assert_eq!(single.data.expiration_ns(), Some(early));
    let query = calendars.try_recv().unwrap();
    assert_eq!(query["start"], "2026-11-27");
    assert_eq!(query["end"], "2026-12-16");
    assert!(calendars.try_recv().is_err());
}

#[rstest]
#[case::ipv4("127.0.0.1:0")]
#[case::ipv6("[::1]:0")]
#[tokio::test]
async fn discovers_unknown_root_on_later_page_and_supports_explicit_root_filter(
    #[case] bind: &str,
) {
    let listener = TcpListener::bind(bind).await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let config = AlpacaDataClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http_trading(origin.clone())
        .build();
    let server = tokio::spawn(async move {
        for (token, root, contracts, next) in [
            (None, None, vec![contract("SPXO")], Some("next/page+2")),
            (
                Some("next/page+2"),
                None,
                vec![contract("SPXW"), contract("SPXZ")],
                None,
            ),
            (None, Some("SPXZ"), vec![contract("SPXZ")], None),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            let request_line = lines.next_line().await.unwrap().unwrap();
            let target = request_line
                .strip_prefix("GET ")
                .unwrap()
                .split_once(' ')
                .unwrap()
                .0;
            let url = Url::parse(&origin).unwrap().join(target).unwrap();
            let params: BTreeMap<_, _> = url.query_pairs().into_owned().collect();
            assert_eq!(url.path(), "/v2/options/contracts");
            assert_eq!(params["underlying_symbols"], "SPX");
            assert_eq!(params["status"], "active");
            assert_eq!(params["show_deliverables"], "true");
            assert_eq!(params["expiration_date_gte"], "2026-12-16");
            assert_eq!(params["expiration_date_lte"], "2026-12-16");
            assert_eq!(params.get("page_token").map(String::as_str), token);
            assert_eq!(params.get("root_symbol").map(String::as_str), root);
            while lines
                .next_line()
                .await
                .unwrap()
                .is_some_and(|line| !line.is_empty())
            {}

            let body = json!({"option_contracts": contracts, "next_page_token": next}).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });

    let date = Some("2026-12-16");
    let all = request_option_catalog(&config, "SPX", None, date, date)
        .await
        .unwrap();
    assert_eq!(all.len(), 3);
    let by_symbol: BTreeMap<_, _> = all
        .iter()
        .map(|row| (row.symbol(), serde_json::to_value(row).unwrap()))
        .collect();
    assert_eq!(by_symbol["SPXO261216C07350000"]["expiration_session"], "AM");
    assert_eq!(by_symbol["SPXW261216C07350000"]["expiration_session"], "PM");
    let unknown = &by_symbol["SPXZ261216C07350000"];
    assert_eq!(unknown["underlying_symbol"], "SPX");
    assert_eq!(unknown["root_symbol"], "SPXZ");
    assert_eq!(unknown["instrument_status"], "unknown_series");
    assert_eq!(unknown.get("expiration_session"), Some(&Value::Null));
    let filtered = request_option_catalog(&config, "SPX", Some("SPXZ"), date, date)
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(serde_json::to_value(&filtered[0]).unwrap(), *unknown);
    server.await.unwrap();
}

#[rstest]
fn loopback_catalog_connects_directly_with_system_proxy_set() {
    // A child process isolates the proxy environment from other tests and HTTP clients.
    let case = stringify!(discovers_unknown_root_on_later_page_and_supports_explicit_root_filter);
    let output = Command::new(std::env::current_exe().unwrap())
        .arg(case)
        .env("http_proxy", "http://127.0.0.1:0")
        .env("HTTP_PROXY", "http://127.0.0.1:0")
        .env("no_proxy", "")
        .env("NO_PROXY", "")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("2 passed"));
}
