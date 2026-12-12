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

//! Read-only snapshot requests against an Alpaca-shaped HTTP server.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, Uri},
    routing::get,
};
use nautilus_alpaca::{
    AlpacaOptionChainFilter, common::enums::AlpacaOptionFeed, config::AlpacaDataClientConfig,
    request_option_chain_snapshot, request_option_snapshots,
};
use nautilus_core::datetime::iso8601_to_unix_nanos;
use nautilus_model::enums::OptionKind;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const CALL: &str = "SPXW261204C07000000";
const PUT: &str = "SPXW261204P07000000";
type Params = BTreeMap<String, String>;
type Requests = Arc<Mutex<Vec<(String, Params)>>>;

#[derive(Clone)]
struct Mock {
    replies: Arc<Mutex<VecDeque<(StatusCode, Value)>>>,
    requests: Requests,
}

async fn reply(
    State(mock): State<Mock>,
    uri: Uri,
    Query(params): Query<Params>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    assert!(!headers.contains_key("user-agent"));
    assert_eq!(headers["apca-api-key-id"], "market-test-key");
    assert_eq!(headers["apca-api-secret-key"], "market-test-secret");
    assert_eq!(headers["content-type"], "application/json");
    mock.requests
        .lock()
        .unwrap()
        .push((uri.path().into(), params));
    let (status, body) = mock.replies.lock().unwrap().pop_front().unwrap_or((
        StatusCode::BAD_REQUEST,
        json!({"message": "unexpected call"}),
    ));
    (status, Json(body))
}

async fn server(replies: Vec<(StatusCode, Value)>) -> (AlpacaDataClientConfig, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaDataClientConfig::builder()
        .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
        .market_data_api_key("market-test-key".into())
        .market_data_api_secret("market-test-secret".into())
        .build();
    let mock = Mock {
        replies: Arc::new(Mutex::new(replies.into())),
        requests: Requests::default(),
    };
    let requests = mock.requests.clone();
    let app = Router::new().fallback(get(reply)).with_state(mock);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (config, requests)
}

fn full_snapshot() -> Value {
    // Wire shape from alpaca-py's test_get_option_chain, including distinct trade/quote times.
    json!({
        "greeks": {"delta": 0.51, "gamma": 0.02, "rho": 0.01, "vega": 0.12, "theta": -0.30},
        "impliedVolatility": 0.245,
        "latestQuote": {"ap": 2.35, "as": 10, "ax":"W", "bp":2.32, "bs":7, "bx":"N", "c":"A", "t":"2026-11-27T15:00:00.123456789Z"},
        "latestTrade": {"p":2.34, "s":1, "x":"N", "c":"I", "t":"2026-11-27T14:58:16.034908416Z"}
    })
}

#[tokio::test]
async fn chain_follows_token_and_preserves_greeks_feed_and_independent_clocks() {
    let (config, requests) = server(vec![
        (StatusCode::OK, json!({"snapshots": {CALL: full_snapshot()}, "next_page_token":"opaque/+2"})),
        (StatusCode::OK, json!({"snapshots": {PUT: {"impliedVolatility":0.0, "greeks":null}}, "next_page_token":null})),
    ]).await;
    let rows = request_option_chain_snapshot(&config, "SPXW", None, Some("2026-12-04"))
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let row = &rows[CALL];
    assert_eq!(row.feed, AlpacaOptionFeed::Opra);
    let greeks = row.greeks.unwrap();
    assert_eq!(greeks.instrument_id.to_string(), format!("{CALL}.ALPACA"));
    assert_eq!(
        (
            greeks.delta,
            greeks.gamma,
            greeks.rho,
            greeks.vega,
            greeks.theta
        ),
        (0.51, 0.02, 0.01, 0.12, -0.30)
    );
    assert_eq!(greeks.mark_iv, Some(0.245));
    assert_eq!(greeks.ts_event, greeks.ts_init);
    assert_eq!(greeks.ts_init.as_u64(), row.observed_ns);
    assert_eq!(
        row.quote.unwrap().ts_event,
        iso8601_to_unix_nanos("2026-11-27T15:00:00.123456789Z").unwrap()
    );
    assert_eq!(
        row.trade.unwrap().ts_event,
        iso8601_to_unix_nanos("2026-11-27T14:58:16.034908416Z").unwrap()
    );
    assert_eq!(row.quote.unwrap().ts_init, greeks.ts_init);
    assert_eq!(row.trade.unwrap().ts_init, greeks.ts_init);
    assert_eq!(row.quote.unwrap().bid_price.to_string(), "2.32");
    assert_eq!(row.quote.unwrap().ask_price.to_string(), "2.35");
    assert_eq!(row.trade.unwrap().price.to_string(), "2.34");
    assert!(rows[PUT].greeks.is_none());
    assert!(rows[PUT].quote.is_none());
    assert_eq!(rows[PUT].implied_volatility, Some(0.0));
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (i, (path, query)) in requests.iter().enumerate() {
        assert_eq!(path, "/v1beta1/options/snapshots/SPXW");
        assert_eq!(query["root_symbol"], "SPXW");
        assert_eq!(query["expiration_date"], "2026-12-04");
        assert_eq!(query["feed"], "opra");
        assert_eq!(query["limit"], "1000");
        assert_eq!(
            query.get("page_token").map(String::as_str),
            (i == 1).then_some("opaque/+2")
        );
    }
}

#[tokio::test]
async fn chain_sends_inclusive_bounds_and_right_on_every_page() {
    const LATER: &str = "SPXW261211P07005250";
    let (config, requests) = server(vec![
        (
            StatusCode::OK,
            json!({"snapshots":{PUT:{}}, "next_page_token":"token/+"}),
        ),
        (StatusCode::OK, json!({"snapshots":{LATER:{}}})),
    ])
    .await;
    let rows = AlpacaOptionChainFilter {
        option_kind: Some(OptionKind::Put),
        expiration_date_gte: Some("2026-12-04"),
        expiration_date_lte: Some("2026-12-11"),
        strike_price_gte: Some(Decimal::from(7000)),
        strike_price_lte: Some(Decimal::new(7_005_250, 3)),
        ..Default::default()
    }
    .request(&config, "SPXW")
    .await
    .unwrap();
    assert_eq!(
        rows.keys().map(String::as_str).collect::<Vec<_>>(),
        [PUT, LATER]
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (i, (path, query)) in requests.iter().enumerate() {
        assert_eq!(path, "/v1beta1/options/snapshots/SPXW");
        assert_eq!(query["root_symbol"], "SPXW");
        assert_eq!(query["type"], "put");
        assert_eq!(query["strike_price_gte"], "7000");
        assert_eq!(query["strike_price_lte"], "7005.25");
        assert_eq!(query["expiration_date_gte"], "2026-12-04");
        assert_eq!(query["expiration_date_lte"], "2026-12-11");
        assert!(!query.contains_key("expiration_date"));
        assert_eq!(
            query.get("page_token").map(String::as_str),
            (i == 1).then_some("token/+")
        );
    }
}

#[tokio::test]
async fn chain_compares_full_years_when_expiry_bounds_span_centuries() {
    let (config, _) = server(vec![(StatusCode::OK, json!({"snapshots":{CALL:{}}}))]).await;
    let rows = AlpacaOptionChainFilter {
        expiration_date_gte: Some("1999-12-31"),
        expiration_date_lte: Some("2100-01-01"),
        ..Default::default()
    }
    .request(&config, "SPXW")
    .await
    .unwrap();
    assert!(rows.contains_key(CALL));
}

#[tokio::test]
async fn chain_accepts_exact_expiry_with_one_sided_strike_filter() {
    let (config, requests) = server(vec![(StatusCode::OK, json!({"snapshots":{CALL:{}}}))]).await;
    let rows = AlpacaOptionChainFilter {
        root: Some("SPXW"),
        expiration_date: Some("2026-12-04"),
        option_kind: Some(OptionKind::Call),
        strike_price_gte: Some(Decimal::new(6_999_999, 3)),
        ..Default::default()
    }
    .request(&config, "SPX")
    .await
    .unwrap();
    assert!(rows.contains_key(CALL));
    let requests = requests.lock().unwrap();
    let (path, query) = &requests[0];
    assert_eq!(path, "/v1beta1/options/snapshots/SPX");
    assert_eq!(query["root_symbol"], "SPXW");
    assert_eq!(query["type"], "call");
    assert_eq!(query["strike_price_gte"], "6999.999");
    assert_eq!(query["expiration_date"], "2026-12-04");
    assert!(!query.contains_key("strike_price_lte"));
    assert!(!query.contains_key("expiration_date_gte"));
    assert!(!query.contains_key("expiration_date_lte"));
}

#[tokio::test]
async fn chain_rejects_rows_outside_the_requested_bounds() {
    let filter = AlpacaOptionChainFilter {
        option_kind: Some(OptionKind::Call),
        expiration_date_lte: Some("2026-12-04"),
        strike_price_gte: Some(Decimal::from(7000)),
        strike_price_lte: Some(Decimal::from(7000)),
        ..Default::default()
    };
    for (symbol, reason) in [
        (PUT, "option type"),
        ("SPXW261207C07000000", "expiration date"),
        ("SPXW261204C06999999", "strike price"),
        ("SPXW261204C07000001", "strike price"),
    ] {
        let (config, _) = server(vec![(StatusCode::OK, json!({"snapshots":{symbol:{}}}))]).await;
        let err = filter.request(&config, "SPXW").await.unwrap_err();
        assert!(err.to_string().contains(reason), "{err:#}");
    }
}

#[tokio::test]
async fn exact_contracts_share_a_request_and_missing_values_stay_optional() {
    let mut row = full_snapshot();
    row.as_object_mut().unwrap().remove("impliedVolatility");
    row["greeks"]["delta"] = json!(0);
    let (mut config, requests) = server(vec![
        (StatusCode::OK, json!({"snapshots":{CALL: row, PUT: {"greeks": {"delta":-0.5}, "impliedVolatility":0.18}}})),
        (StatusCode::OK, json!({"snapshots":{}})),
    ]).await;
    config.option_feed = Some(AlpacaOptionFeed::Indicative);
    let batch = request_option_snapshots(&config, &[CALL.into(), PUT.into()])
        .await
        .unwrap();
    assert_eq!(batch[CALL].feed, AlpacaOptionFeed::Indicative);
    assert_eq!(batch[CALL].greeks.unwrap().delta, 0.);
    assert_eq!(batch[CALL].greeks.unwrap().mark_iv, None);
    assert!(batch[PUT].greeks.is_none());
    assert_eq!(batch[PUT].implied_volatility, Some(0.18));
    let missing = request_option_snapshots(&config, &[PUT.into()])
        .await
        .unwrap();
    assert!(missing.is_empty());
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].0, "/v1beta1/options/snapshots");
    assert_eq!(requests[0].1["symbols"], format!("{CALL},{PUT}"));
    assert_eq!(requests[0].1["feed"], "indicative");
    assert_eq!(requests[1].1["symbols"], PUT);
}

#[tokio::test]
async fn page_failure_or_token_cycle_fails_the_whole_query() {
    let page = json!({"snapshots":{CALL:full_snapshot()},"next_page_token":"same"});
    for (reply, error) in [
        (
            (
                StatusCode::FORBIDDEN,
                json!({"message":"subscription required"}),
            ),
            "403",
        ),
        ((StatusCode::OK, page.clone()), "repeated a token"),
    ] {
        let (config, requests) = server(vec![(StatusCode::OK, page.clone()), reply]).await;
        let err = request_option_chain_snapshot(&config, "SPY", None, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(error), "{err:#}");
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|(_, q)| q["feed"] == "opra"));
    }
}

#[tokio::test]
async fn invalid_arguments_issue_no_market_requests() {
    let (config, requests) = server(vec![]).await;
    for symbols in [vec![], vec!["SPY".into()], vec![CALL.into(); 101]] {
        assert!(request_option_snapshots(&config, &symbols).await.is_err());
    }
    for (name, root, date) in [
        ("../SPY", None, None),
        ("SPXW", Some("SPXO"), None),
        ("SPY", None, Some("Friday")),
    ] {
        assert!(
            request_option_chain_snapshot(&config, name, root, date)
                .await
                .is_err()
        );
    }
    let base = AlpacaOptionChainFilter::default();
    for filter in [
        AlpacaOptionChainFilter {
            expiration_date_lte: Some("2026-02-30"),
            ..base
        },
        AlpacaOptionChainFilter {
            expiration_date: Some("2026-12-04"),
            expiration_date_gte: Some("2026-12-04"),
            ..base
        },
        AlpacaOptionChainFilter {
            expiration_date_gte: Some("2026-12-11"),
            expiration_date_lte: Some("2026-12-04"),
            ..base
        },
        AlpacaOptionChainFilter {
            strike_price_gte: Some(Decimal::NEGATIVE_ONE),
            ..base
        },
        AlpacaOptionChainFilter {
            strike_price_gte: Some(Decimal::from(7001)),
            strike_price_lte: Some(Decimal::from(7000)),
            ..base
        },
    ] {
        assert!(filter.request(&config, "SPXW").await.is_err());
    }
    assert!(requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn underlying_and_explicit_root_are_independent_filters() {
    let page = json!({"snapshots":{CALL:full_snapshot()}});
    let (config, requests) =
        server(vec![(StatusCode::OK, page.clone()), (StatusCode::OK, page)]).await;
    let rows = request_option_chain_snapshot(&config, "SPX", Some("SPXW"), None)
        .await
        .unwrap();
    assert!(rows.contains_key(CALL));
    let err = request_option_chain_snapshot(&config, "SPX", Some("SPXO"), None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Unexpected root"));
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0].0, "/v1beta1/options/snapshots/SPX");
    assert_eq!(requests[0].1["root_symbol"], "SPXW");
}
