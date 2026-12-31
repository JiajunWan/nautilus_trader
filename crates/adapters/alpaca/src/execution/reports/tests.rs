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

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{Json, Router, extract::Query, http::StatusCode, routing::get};
use nautilus_common::{
    messages::execution::TradingCommand,
    msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
};
use nautilus_live::testing::ExecutionHarness;
use nautilus_model::{
    enums::{OrderStatus, OrderType},
    identifiers::{ClientId, TraderId},
    orders::{Order, OrderTestBuilder},
};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;
use crate::{
    config::AlpacaDataClientConfig,
    market_data::{HistoryKind, HistoryRequest, stock_history},
    provider::load_instrument,
};

const EARLY: &str = "2026-11-20T14:30:00.123456788Z";
const TAIL: &str = "2026-11-20T14:30:00.123456789Z";
const SAME_TAIL: &str = "2026-11-20T09:30:00.123456789-05:00";
const CONTRACT: &str = "SPY261218C00600000";

// Reduced Alpaca Paper responses with anonymized order IDs, contracts, timestamps and prices
const MLEG_ORDER: &str = include_str!("../../../test_data/mleg_order_reference.json");

#[rstest]
fn report_price_rejects_unrepresentable_significant_digits() {
    assert!(report_price(Decimal::new(1, 19)).is_err());
    let padded = Decimal::from_str_exact("3.0200000000000000000").unwrap();
    assert_eq!(report_price(padded).unwrap().to_string(), "3.02");
}

#[rstest]
#[case::legacy(json!({"currency":"USD","cash":"25.50"}), "25.50", "25.50")]
#[case::leveraged(
    json!({"currency":"USD","cash":"25.50","buying_power":"200","options_buying_power":"10"}),
    "25.50", "25.50",
)]
#[case::restricted(
    json!({"currency":"USD","cash":"25.50","buying_power":"200","non_marginable_buying_power":"20","effective_buying_power":"15.003"}),
    "25.50", "15.00",
)]
#[case::deficit_without_power(json!({"currency":"USD","cash":"-10"}), "-10.00", "-10.00")]
#[case::over_limit(json!({"currency":"USD","cash":"25.50","buying_power":"-7"}), "25.50", "0.00")]
fn account_keeps_cash_balance_distinct_from_buying_power(
    #[case] response: Value,
    #[case] total: &str,
    #[case] free: &str,
) {
    let account: Account = serde_json::from_value(response).unwrap();
    let state = account
        .to_state(AccountId::from("ALPACA-001"), AccountType::Margin, 1.into())
        .unwrap();
    let balance = state.balances[0];
    assert_eq!(balance.total, Money::from(format!("{total} USD").as_str()));
    assert_eq!(balance.free, Money::from(format!("{free} USD").as_str()));
    assert_eq!(balance.total, balance.free + balance.locked);
    assert!(state.margins.is_empty());
}

#[rstest]
#[case::cash_account(AccountType::Cash, json!({"buying_power":"200","options_buying_power":"100"}), "-10 USD")]
#[case::margin_without_power(AccountType::Margin, json!({"effective_buying_power":"0","buying_power":"200","options_buying_power":"-1"}), "-10 USD")]
#[case::margin_stock_power(AccountType::Margin, json!({"buying_power":"200"}), "0 USD")]
#[case::margin_non_marginable_power(AccountType::Margin, json!({"non_marginable_buying_power":"50"}), "0 USD")]
#[case::margin_option_power(AccountType::Margin, json!({"options_buying_power":"100"}), "0 USD")]
fn account_reports_negative_cash_without_granting_cash_credit(
    #[case] account_type: AccountType,
    #[case] mut fields: Value,
    #[case] free: &str,
) {
    fields["cash"] = json!("-10");
    fields["currency"] = json!("USD");
    let account: Account = serde_json::from_value(fields).unwrap();
    let state = account
        .to_state(AccountId::from("ALPACA-001"), account_type, 1.into())
        .unwrap();
    let balance = state.balances[0];
    assert_eq!(balance.total, Money::from("-10 USD"));
    assert_eq!(balance.free, Money::from(free));
    assert_eq!(balance.free + balance.locked, balance.total);
    assert_eq!(state.info.unwrap().get_str("cash"), Some("-10"));
}

#[rstest]
#[case::stock("SPY", "500.00", None)]
#[case::option(CONTRACT, "5.00", None)]
#[case::option_over_notional_limit(CONTRACT, "5.00", Some(499))]
#[tokio::test]
async fn margin_cash_deficit_respects_native_order_risk(
    #[case] symbol: &str,
    #[case] limit: &str,
    #[case] max_notional: Option<u32>,
) {
    let stock = json!({"symbol":"SPY","class":"us_equity","exchange":"ARCA","status":"active",
        "tradable":true,"fractionable":true});
    let option = json!({"symbol":CONTRACT,"underlying_symbol":"SPY","root_symbol":"SPY",
        "expiration_date":"2026-12-18","type":"call","style":"american","strike_price":"600",
        "size":"100","multiplier":"100","status":"active","tradable":true,"ppind":true,
        "deliverables":[{"type":"equity","symbol":"SPY","amount":"100",
            "allocation_percentage":"100","settlement_method":"CCC","delayed_settlement":false}]});
    let app = Router::new()
        .route("/v2/assets/SPY", get(move || async { Json(stock) }))
        .route(
            &format!("/v2/options/contracts/{CONTRACT}"),
            get(move || async { Json(option) }),
        )
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({
                    "currency":"USD","cash":"-1250","effective_buying_power":"20000",
                    "options_buying_power":"5000","non_marginable_buying_power":"5000"
                }))
            }),
        );
    let http = client(app).await;
    let id = instrument_id(symbol).unwrap();
    let instrument = load_instrument(&http, id, 1.into()).await.unwrap();
    let account_id = AccountId::from("ALPACA-001");
    let state = account_state(&http, account_id, AccountType::Margin)
        .await
        .unwrap();
    let harness = ExecutionHarness::new(
        TraderId::from("TESTER-001"),
        ClientId::from("ALPACA"),
        account_id,
        instrument,
    );
    harness
        .cache()
        .borrow_mut()
        .add_account(state.into())
        .unwrap();
    if let Some(max) = max_notional {
        harness
            .risk_engine()
            .borrow_mut()
            .set_max_notional_per_order(id, Decimal::from(max));
    }
    let (handler, commands) = get_typed_into_message_saving_handler::<TradingCommand>(None);
    msgbus::register_trading_command_endpoint(
        MessagingSwitchboard::exec_engine_queue_execute(),
        handler,
    );
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from(limit))
        .build();
    harness.submit_via_risk(&order);
    let cached = harness.cache().borrow();
    let cached_order = cached.order(&order.client_order_id()).unwrap();
    if max_notional.is_some() {
        assert!(commands.get_messages().is_empty());
        assert_eq!(cached_order.status(), OrderStatus::Denied);
        assert!(
            cached_order
                .last_event()
                .message()
                .unwrap()
                .starts_with("NOTIONAL_EXCEEDS_MAX_PER_ORDER")
        );
    } else {
        let forwarded = commands.get_messages();
        assert!(
            matches!(&forwarded[..], [TradingCommand::SubmitOrder(cmd)] if cmd.client_order_id == order.client_order_id()),
            "{:?}",
            cached_order.last_event().message()
        );
    }
}

#[rstest]
#[case::cash_account(AccountType::Cash, Some("7.00"))]
#[case::partial_margin_snapshot(AccountType::Margin, None)]
fn account_preserves_legacy_equity_and_optional_margin_fields(
    #[case] account_type: AccountType,
    #[case] maintenance: Option<&str>,
) {
    let account: Account = serde_json::from_value(json!({
        "currency":"USD","cash":"25.50","portfolio_value":"45.509",
        "initial_margin":"10.245","maintenance_margin":maintenance,
    }))
    .unwrap();
    let state = account
        .to_state(AccountId::from("ALPACA-001"), account_type, 1.into())
        .unwrap();
    assert!(state.margins.is_empty());
    let info = state.info.unwrap();
    assert_eq!(info.get_str("equity"), Some("45.509"));
    assert_eq!(info.get_str("initial_margin"), Some("10.245"));
    assert_eq!(info.get_str("maintenance_margin"), maintenance);
    assert!(!info.contains_key("daytrading_buying_power"));
}

async fn client(app: Router) -> AlpacaHttpClient {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaDataClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http_trading(format!("http://{}", listener.local_addr().unwrap()))
        .build();
    tokio::spawn(axum::serve(listener, app).into_future());
    AlpacaHttpClient::for_trading_data(&config).unwrap()
}

fn order_row(id: usize, submitted: &str, symbol: &str) -> Value {
    json!({
        "id": id.to_string(), "client_order_id": format!("client-{id}"), "symbol": symbol,
        "status": "filled", "type": "market", "time_in_force": "day", "filled_qty": "1",
        "created_at": submitted, "submitted_at": submitted,
    })
}

#[rstest]
#[case::missing("us_equity", "simple", None)]
#[case::zero("us_equity", "simple", Some("0"))]
#[case::negative("us_equity", "", Some("-1"))]
#[case::option("us_option", "simple", Some("10"))]
#[case::group("us_equity", "bracket", Some("10"))]
fn missing_shares_require_a_positive_simple_equity_notional(
    #[case] asset: &str,
    #[case] class: &str,
    #[case] amount: Option<&str>,
) {
    let mut row = order_row(42, EARLY, "SPY");
    row["asset_class"] = json!(asset);
    row["order_class"] = json!(class);
    row["side"] = json!("buy");
    row["notional"] = json!(amount);
    let order: BrokerOrder = serde_json::from_value(row).unwrap();
    assert!(!order.unknown_notional_quantity());
    let error = order
        .to_report(AccountId::from("ALPACA-001"), None, 0.into())
        .unwrap_err();
    assert!(error.to_string().contains("missing base quantity"));
}

#[rstest]
#[case::flat(false)]
#[case::nested(true)]
#[tokio::test]
async fn order_pages_resolve_only_referenced_combo_parents(#[case] nested: bool) {
    let mut fixture: Value = serde_json::from_str(MLEG_ORDER).unwrap();
    let reference = fixture["listed"].take();
    let detail = fixture["detail"].take();
    let mut complete = detail.clone();
    complete["id"] = json!("complete");
    complete["client_order_id"] = json!("other-spread");
    complete["legs"] = Value::Null;
    let rows = [order_row(1, EARLY, "SPY"), reference, complete];
    let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let http = client(
        Router::new()
            .route("/v2/orders", get(move || async { Json(rows) }))
            .route(
                "/v2/orders/combo",
                get(move |Query(query): Query<HashMap<String, String>>| {
                    tx.send(query).unwrap();
                    async move { Json(detail) }
                }),
            ),
    )
    .await;

    let rows = if nested {
        nested_account_orders(&http, false, false).await
    } else {
        orders(&http, None, false, None, None).await
    }
    .unwrap();

    assert_eq!(requests.try_recv().unwrap()["nested"], "true");
    assert!(requests.try_recv().is_err());
    let [stock, parent, other] = rows.as_slice() else {
        panic!("Expected all three orders in the original page order");
    };
    assert_eq!(stock.id, "1");
    assert_eq!(other.id, "complete");
    assert_eq!(parent.id, "combo");
    assert_eq!(parent.client_order_id, "spread");
    assert_eq!(parent.order_type, "limit");
    assert_eq!(parent.status, "filled");
    assert_eq!(parent.filled_qty, Decimal::ONE);
    assert_eq!(parent.filled_avg_price, Some(Decimal::new(52, 2)));
    let legs = parent.legs.as_ref().unwrap();
    assert_eq!(legs.len(), 2);
    assert_eq!(legs[0].id, "long");
    assert_eq!(legs[1].id, "short");
}

#[tokio::test]
async fn combo_references_still_require_a_valid_order_detail() {
    let mut fixture: Value = serde_json::from_str(MLEG_ORDER).unwrap();
    let reference = fixture["listed"].take();
    let rows = [reference.clone()];
    let http = client(
        Router::new()
            .route("/v2/orders", get(move || async { Json(rows) }))
            .route("/v2/orders/combo", get(move || async { Json(reference) })),
    )
    .await;

    let e = orders(&http, None, false, None, None).await.unwrap_err();
    assert!(e.to_string().contains("JSON Data error"));
}

#[rstest]
#[case::all(false, false)]
#[case::option_contract(true, false)]
#[case::bounded(false, true)]
#[case::bounded_option(true, true)]
#[tokio::test]
async fn orders_follow_the_last_raw_id_across_equal_timestamps(
    #[case] scoped: bool,
    #[case] bounded: bool,
) {
    let http = client(Router::new().route(
        "/v2/orders",
        get(
            move |Query(query): Query<HashMap<String, String>>| async move {
                assert_eq!(query["limit"], "500");
                assert_eq!(query["direction"], "asc");
                assert_eq!(
                    query["asset_class"],
                    if scoped {
                        "us_option"
                    } else {
                        "us_equity,us_option"
                    }
                );
                let rows = match query.get("after_order_id").map(String::as_str) {
                    None => {
                        assert_eq!(query["after"], "2026-11-19T00:00:00Z");
                        assert_eq!(
                            query.get("until").map(String::as_str),
                            bounded.then_some(TAIL)
                        );
                        (0..500)
                            .map(|id| order_row(id, EARLY, "SPY261218P00600000"))
                            .collect()
                    }
                    Some("499") => {
                        assert!(!query.contains_key("after") && !query.contains_key("until"));
                        vec![
                            order_row(500, EARLY, CONTRACT),
                            order_row(501, SAME_TAIL, CONTRACT),
                        ]
                    }
                    cursor => panic!("Unexpected order cursor {cursor:?}"),
                };
                Json::<Vec<Value>>(rows)
            },
        ),
    ))
    .await;
    let instrument = scoped.then(|| InstrumentId::from("SPY261218C00600000.ALPACA"));
    let start = Some(timestamp("2026-11-19T00:00:00Z").unwrap());
    let end = bounded.then(|| timestamp(TAIL).unwrap());
    let rows = orders(&http, instrument, false, start, end).await.unwrap();
    let first = if scoped { 500 } else { 0 };
    let last = if bounded { 501 } else { 502 };
    assert_eq!(
        rows.into_iter().map(|r| r.id).collect::<Vec<_>>(),
        (first..last).map(|id| id.to_string()).collect::<Vec<_>>()
    );
}

#[rstest]
#[case::successful_retry(false)]
#[case::retry_budget_spent(true)]
#[tokio::test]
async fn discovery_retries_only_the_failed_order_page(#[case] fail_third_page: bool) {
    let cursors = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::clone(&cursors);
    let http = client(Router::new().route(
        "/v2/orders",
        get(move |Query(query): Query<HashMap<String, String>>| {
            assert_eq!(query["status"], "open");
            let mut requests = requests.lock().unwrap();
            requests.push(query.get("after_order_id").cloned());
            let rows = match (requests.len(), requests.last().unwrap().as_deref()) {
                (1, None) => Ok(0..500),
                (2, Some("499")) => Err(StatusCode::SERVICE_UNAVAILABLE),
                (3, Some("499")) => Ok(500..1000),
                (4, Some("999")) if fail_third_page => Err(StatusCode::BAD_GATEWAY),
                (4, Some("999")) => Ok(1000..1001),
                _ => panic!("Unexpected order page sequence: {requests:?}"),
            };
            async move {
                rows.map(|ids| {
                    Json(
                        ids.map(|id| order_row(id, EARLY, CONTRACT))
                            .collect::<Vec<_>>(),
                    )
                })
            }
        }),
    ))
    .await;

    let result = open_orders_for_discovery(&http).await;
    if fail_third_page {
        let error = result.unwrap_err();
        let error = error.downcast_ref::<crate::http::AlpacaApiError>().unwrap();
        assert_eq!(error.status, StatusCode::BAD_GATEWAY.as_u16());
    } else {
        assert_eq!(
            result
                .unwrap()
                .into_iter()
                .map(|row| row.id)
                .collect::<Vec<_>>(),
            (0..1001).map(|id| id.to_string()).collect::<Vec<_>>()
        );
    }
    let cursors = cursors.lock().unwrap();
    assert_eq!(
        cursors.iter().map(Option::as_deref).collect::<Vec<_>>(),
        [None, Some("499"), Some("499"), Some("999")]
    );
}

#[rstest]
#[case::point(true, true, 100..102)]
#[case::from(true, false, 100..103)]
#[case::through(false, true, 0..102)]
#[case::unbounded(false, false, 0..103)]
#[tokio::test]
async fn fills_keep_inclusive_transaction_times_across_pages(
    #[case] from: bool,
    #[case] through: bool,
    #[case] expected: std::ops::Range<usize>,
) {
    let handler = move |Query(query): Query<HashMap<String, String>>| async move {
        assert_eq!(query["order_id"], "fixture");
        assert_eq!(
            query.get("after").map(String::as_str),
            from.then_some("2026-11-20T14:30:00.122456789Z")
        );
        assert_eq!(
            query.get("until").map(String::as_str),
            through.then_some("2026-11-20T14:30:00.124456789Z")
        );
        let ids = match query.get("page_token").map(String::as_str) {
            None => 0..100,
            Some("99") => 100..103,
            token => panic!("Unexpected fill cursor {token:?}"),
        };
        let rows = ids.map(|id| {
            let time = match id {
                0..100 => EARLY,
                100 => TAIL,
                101 => SAME_TAIL,
                _ => "2026-11-20T14:30:00.123456790Z",
            };
            json!({
                "id": id.to_string(), "order_id": "fixture", "symbol": "SPY", "side": "buy",
                "qty": "1", "cum_qty": (id + 1).to_string(), "price": "600", "transaction_time": time,
            })
        });
        Json(rows.collect::<Vec<_>>())
    };
    let http = client(Router::new().route("/v2/account/activities/FILL", get(handler))).await;
    let t = timestamp(TAIL).unwrap();
    let rows = fills(
        &http,
        Some(VenueOrderId::from("fixture")),
        from.then_some(t),
        through.then_some(t),
    )
    .await
    .unwrap();
    assert_eq!(
        rows.into_iter().map(|row| row.id).collect::<Vec<_>>(),
        expected.map(|id| id.to_string()).collect::<Vec<_>>()
    );
}

#[rstest]
#[case::account(None)]
#[case::order(Some(VenueOrderId::from("fixture")))]
#[tokio::test]
async fn fills_reject_a_nonconsecutive_repeated_cursor(#[case] order_id: Option<VenueOrderId>) {
    let http = client(Router::new().route(
        "/v2/account/activities/FILL",
        get(
            move |Query(query): Query<HashMap<String, String>>| async move {
                assert_eq!(
                    query.get("order_id").map(String::as_str),
                    order_id.as_ref().map(VenueOrderId::as_str),
                );
                let cursor = match query.get("page_token").map(String::as_str) {
                    None | Some("second") => "first",
                    Some("first") => "second",
                    other => panic!("Unexpected fill cursor {other:?}"),
                };
                Json(
                    (0..100)
                        .map(|i| {
                            json!({
                                "id": if i == 99 {cursor.to_owned()} else {format!("{cursor}-{i}")},
                                "order_id": "fixture", "symbol": "SPY", "side": "buy", "qty": "1",
                                "cum_qty": "1", "price": "600", "transaction_time": TAIL,
                            })
                        })
                        .collect::<Vec<_>>(),
                )
            },
        ),
    ))
    .await;
    let error = fills(&http, order_id, None, None).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "Alpaca FILL activities pagination repeated a token"
    );
}

#[rstest]
#[case::cycle(None)]
#[case::limit_met(Some(2))]
#[tokio::test]
async fn history_checks_only_cursors_needed_to_serve_the_request(#[case] limit: Option<usize>) {
    let http = client(Router::new().route(
        "/v2/stocks/SPY/quotes",
        get(|Query(query): Query<HashMap<String, String>>| async move {
            Json(match query.get("page_token").map(String::as_str) {
                None => json!({"quotes": [], "next_page_token": "first"}),
                Some("first") => json!({"quotes": [1], "next_page_token": "second"}),
                Some("second") => json!({"quotes": [2], "next_page_token": "first"}),
                other => panic!("Unexpected quote cursor {other:?}"),
            })
        }),
    ))
    .await;
    let spec = HistoryRequest {
        now: 0.into(),
        start: None,
        end: None,
        limit,
        timeframe: None,
        feeds: vec!["sip"],
    };
    let (rows, error) = stock_history::<u8, _>(
        &http,
        InstrumentId::from("SPY.ALPACA"),
        HistoryKind::Quotes,
        &spec,
        |_| unreachable!("Single-feed history does not inspect timestamps"),
        |row| Ok(Some(row)),
        |_| unreachable!("Single-feed history does not inspect timestamps"),
    )
    .await;
    assert_eq!(rows, [vec![1, 2]]);

    if limit.is_some() {
        assert!(error.is_none());
    } else {
        assert_eq!(
            error.unwrap().root_cause().to_string(),
            "Alpaca quotes pagination repeated a token"
        );
    }
}
