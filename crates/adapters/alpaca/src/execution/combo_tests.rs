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

use std::{cell::RefCell, rc::Rc};

#[path = "../../tests/common/mod.rs"]
mod common;

use axum::{Json, Router, extract::Query, routing::get};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    cache::Cache,
    live::runner::set_exec_event_sender,
    messages::{ExecutionEvent, ExecutionReport},
};
use nautilus_live::SocketControl;
use nautilus_model::{
    enums::{AccountType, OptionKind, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{OrderEventAny, order::spec::OrderReleasedSpec},
    identifiers::{TraderId, new_generic_spread_id},
    instruments::OptionContract,
    orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
    types::{Price, Quantity},
};
use rstest::rstest;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use ustr::Ustr;

use super::*;

const LONG: &str = "SPXW261120C07395000";
const SHORT: &str = "SPXW261120C07400000";
const INDEX_LEGS: [&str; 2] = [LONG, SHORT];
const EQUITY_LEGS: [&str; 2] = ["AAPL261120C00245000", "AAPL261120C00250000"];
const ROLL_LEGS: [&str; 2] = [EQUITY_LEGS[0], "AAPL261218C00250000"];
const TS: &str = "2026-11-18T16:38:25.107400871Z";

const WS_TIME: &str = "2026-11-18T16:38:25.108001111Z";
const SUBMITTED: &str = "2026-11-18T16:38:25.108000111Z";
const UPDATED: &str = "2026-11-18T16:38:25.800000222Z";
const FILLED: &str = "2026-11-18T16:38:25.700000333Z";
const LEG_FILLED: &str = "2026-11-18T16:38:25.600000444Z";

fn legs(symbols: [&str; 2], asset_class: AssetClass) -> [InstrumentAny; 2] {
    symbols.map(|symbol| {
        let id = crate::provider::instrument_id(symbol).unwrap();
        let currency = Currency::USD();
        OptionContract::builder()
            .instrument_id(id)
            .raw_symbol(id.symbol)
            .asset_class(asset_class)
            .underlying(Ustr::from(if asset_class == AssetClass::Index {
                "SPX"
            } else {
                "AAPL"
            }))
            .option_kind(OptionKind::Call)
            .strike_price(Price::from(match symbol {
                LONG => "7395",
                SHORT => "7400",
                symbol if symbol == EQUITY_LEGS[0] => "245",
                _ => "250",
            }))
            .strike_currency(currency)
            .quote_currency(currency)
            .settlement_currency(currency)
            .activation_ns(0.into())
            .expiration_ns(
                if symbol == ROLL_LEGS[1] {
                    "2026-12-18T21:00:00Z"
                } else {
                    "2026-11-20T21:00:00Z"
                }
                .parse()
                .unwrap(),
            )
            .price_precision(2)
            .price_increment(Price::from("0.05"))
            .multiplier(Quantity::from(100))
            .lot_size(Quantity::from(1))
            .ts_event(0.into())
            .ts_init(0.into())
            .build()
            .unwrap()
            .into()
    })
}

fn response(id: &str, status: &str, [long, short]: [&str; 2]) -> Value {
    let filled = status == "filled";
    let closing = matches!(id, "COMBO-CLOSE" | "COMBO-CANCEL");
    let child = |symbol, side, intent, price, suffix| {
        json!({
            "id": format!("{id}-{suffix}"), "client_order_id": format!("{id}-CHILD-{suffix}"),
            "symbol": symbol, "asset_class": "us_option", "order_class": "mleg",
            "side": side, "position_intent": intent, "ratio_qty": "1",
            "qty": "1", "filled_qty": if filled { "1" } else { "0" },
            "filled_avg_price": filled.then_some(price), "status": status,
            "time_in_force": "day", "created_at": TS, "filled_at": filled.then_some(TS),
        })
    };
    let mut legs = if closing {
        [
            child(long, "sell", "sell_to_close", "25.30", "A"),
            child(short, "buy", "buy_to_close", "24.00", "B"),
        ]
    } else {
        [
            child(long, "buy", "buy_to_open", "24.50", "A"),
            child(short, "sell", "sell_to_open", "22.70", "B"),
        ]
    };
    legs[1]["type"] = Value::Null;
    if id == "COMBO-ROLL" {
        legs[0]["position_intent"] = json!("buy_to_close");
        if filled {
            legs.reverse();
        }
    }
    json!({
        "id": format!("{id}-PARENT"), "client_order_id": id, "symbol": "", "asset_class": "",
        "order_class": "mleg", "side": "", "qty": "1", "filled_qty": if filled { "1" } else { "0" },
        "limit_price": if closing { "-1.25" } else { "1.95" },
        "filled_avg_price": filled.then_some(if closing { "-1.30" } else { "1.80" }),
        "type": "limit", "time_in_force": "day", "status": status, "created_at": TS,
        "filled_at": filled.then_some(TS),
        "legs": legs
    })
}

#[rstest]
fn targeted_combo_uses_leg_identity_across_replacements() {
    let mut previous: BrokerOrder =
        serde_json::from_value(response("A", "replaced", INDEX_LEGS)).unwrap();
    let mut next: BrokerOrder = serde_json::from_value(response("B", "new", INDEX_LEGS)).unwrap();
    previous.replaced_by = Some(next.id.clone());
    next.replaces = Some(previous.id.clone());
    next.legs.as_mut().unwrap().reverse();
    assert!(previous.links_to(&next));
    let (spread, _) = previous.spread_ids().unwrap();
    let state = OrderState::default();
    assert!(
        state
            .validate_query_row(&next, None, Some(spread), true)
            .is_ok()
    );
    next.legs.as_mut().unwrap()[0].symbol = EQUITY_LEGS[0].into();
    assert!(!previous.links_to(&next));
    assert!(
        state
            .validate_query_row(&next, None, Some(spread), true)
            .is_err()
    );
}

#[rstest]
#[tokio::test]
async fn only_a_complete_finalized_combo_status_publishes_fills(
    #[values(false, true)] reconciled_acceptance: bool,
) {
    let name = "COMBO-OPEN";
    let row = response(name, "filled", INDEX_LEGS);
    let parent: BrokerOrder = serde_json::from_value(row.clone()).unwrap();
    let spread = parent.spread_ids().unwrap().0;
    let venue = parent.venue_id().unwrap();
    let detail = row.clone();
    let listing = Arc::new(Mutex::new(row.clone()));
    let orders = Arc::clone(&listing);
    let app = Router::new()
        .route(
            "/v2/orders:by_client_order_id",
            get(async move || Json(detail)),
        )
        .route(
            "/v2/orders",
            get(async move || Json([orders.lock().unwrap().clone()])),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
        .build();

    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let core = ExecutionClientCore::new(
        "TEST-001".into(),
        "ALPACA".into(),
        *ALPACA,
        OmsType::Netting,
        config.account_id,
        AccountType::Margin,
        None,
        Rc::new(RefCell::new(Cache::default())),
    );
    let mut client = AlpacaExecutionClient::new(core, &config).unwrap();
    let (emitter, mut events) = combo_emitter();
    client.emitter = emitter;
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(spread)
        .client_order_id(name.into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("1.95"))
        .submit(true)
        .build();
    client.order_state().unwrap().register(&order);

    let fills = client
        .generate_fill_reports(GenerateFillReports::new(
            UUID4::new(),
            0.into(),
            Some(spread),
            None,
            None,
            None,
            None,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].venue_order_id, venue);
    assert!(events.is_empty());

    if reconciled_acceptance {
        let receipt = serde_json::from_value(response(name, "pending_new", INDEX_LEGS)).unwrap();
        let mut state = client.order_state().unwrap();
        state.apply_combo(&receipt, &client.emitter, None).unwrap();
        let accepted = TestOrderEventStubs::accepted(&order, config.account_id, venue);
        order.apply(accepted.clone()).unwrap();
        state.observe_reconciled_order(&order, &accepted);
    }

    let cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        0.into(),
        false,
        Some(spread),
        None,
        None,
        None,
        None,
    );
    let collect = async || {
        let task = client.generate_order_status_reports_task(&cmd).unwrap();
        task.collection.await;
        assert!(events.is_empty());
        task.finish
    };
    drop(collect().await);
    listing.lock().unwrap()["legs"][1]["filled_avg_price"] = Value::Null;
    let finish = collect().await;
    assert!(finish().unwrap_err().is::<combos::IncompleteFill>());
    assert!(events.is_empty());

    let client_id = order.client_order_id();
    for legs in [Value::Null, json!([row["legs"][0]])] {
        let mut incomplete = row.clone();
        incomplete["legs"] = legs;
        *listing.lock().unwrap() = incomplete.clone();
        let finish = collect().await;
        assert!(finish().unwrap_err().is::<combos::IncompleteFill>());
        assert!(events.is_empty());

        let incomplete = serde_json::from_value(incomplete).unwrap();
        assert!(
            client
                .order_state()
                .unwrap()
                .validate_query_row(&incomplete, Some(client_id), Some(spread), true)
                .is_err()
        );
    }

    *listing.lock().unwrap() = row;
    let finish = collect().await;
    let reports = finish().unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].order_status, OrderStatus::Filled);
    if !reconciled_acceptance {
        assert!(matches!(
            events.try_recv(),
            Ok(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
        ));
    }

    for id in INDEX_LEGS
        .map(|leg| crate::provider::instrument_id(leg).unwrap())
        .into_iter()
        .chain([spread])
    {
        assert!(
            matches!(events.try_recv(), Ok(ExecutionEvent::Order(OrderEventAny::Filled(fill)))
            if fill.instrument_id == id)
        );
    }

    client
        .order_state()
        .unwrap()
        .apply_combo(&parent, &client.emitter, Some(now()))
        .unwrap();
    let replay = client.generate_order_status_reports(&cmd).await.unwrap();
    assert_eq!(replay[0].order_status, OrderStatus::Filled);
    assert!(events.is_empty());
    server.abort();
}

#[rstest]
#[case::missing(None)]
#[case::null(Some(Value::Null))]
fn requires_type_for_parents_and_standalone_orders(#[case] order_type: Option<Value>) {
    let parent = response("COMBO-OPEN", "new", INDEX_LEGS);
    let mut standalone = parent["legs"][0].clone();
    standalone["order_class"] = json!("simple");
    for mut order in [parent, standalone] {
        order.as_object_mut().unwrap().remove("type");
        if let Some(value) = &order_type {
            order["type"] = value.clone();
        }
        let error = serde_json::from_value::<BrokerOrder>(order).unwrap_err();
        assert!(error.to_string().contains("type"));
    }
}

#[rstest]
fn accepts_an_equity_leg_in_a_broker_mleg_response() {
    let mut parent = response("COMBO-OPEN", "new", EQUITY_LEGS);
    let stock = &mut parent["legs"][0];
    stock["symbol"] = json!("AAPL");
    stock["asset_class"] = json!("us_equity");
    stock["qty"] = json!("100");
    stock["ratio_qty"] = json!("100");
    let order: BrokerOrder = serde_json::from_value(parent).unwrap();
    let legs = order.legs.unwrap();
    assert_eq!(legs.len(), 2);
    assert_eq!(legs[0].symbol, "AAPL");
    assert!(!legs[0].supported());
}

fn spread_claims(ids: &[InstrumentId]) -> Cache {
    let mut cache = Cache::default();
    cache
        .set_external_order_claims("OWNER-001".into(), ids)
        .unwrap();
    cache
}

#[tokio::test]
async fn startup_scope_selects_spread_parents_and_leg_positions_independently() {
    let instruments = legs(EQUITY_LEGS, AssetClass::Equity);
    let [long, short] = instruments.each_ref().map(Instrument::id);
    let legs = [(long, 1), (short, -1)];
    let spread = new_generic_spread_id(&legs).unwrap();
    let other = crate::provider::instrument_id(ROLL_LEGS[1]).unwrap();
    let excluded = new_generic_spread_id(&[(long, 1), (other, -1)]).unwrap();
    let mut cache = spread_claims(&[spread, excluded]);

    // Only the selected claim has an instrument definition
    let definition =
        option_spread::definition(spread, &legs, &[&instruments[0], &instruments[1]], 0.into())
            .unwrap();
    cache.add_instrument(definition.into()).unwrap();
    let (requests, mut queries) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                requests.send(q.contains_key("nested")).unwrap();
                async move {
                    let mut rows = vec![
                        response("external", "new", EQUITY_LEGS),
                        response("excluded", "new", ROLL_LEGS),
                    ];

                    if q["status"] == "all" {
                        rows.push(response("local", "filled", EQUITY_LEGS));
                    }
                    Json(rows)
                }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        )
        .route(
            "/v2/positions",
            get(|| async {
                Json(json!([{
                    "symbol":EQUITY_LEGS[0], "asset_class":"us_option", "qty":"1",
                    "side":"long", "avg_entry_price":"24.50"
                }]))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
        .build();

    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let core = ExecutionClientCore::new(
        "TEST-001".into(),
        "ALPACA".into(),
        *ALPACA,
        OmsType::Netting,
        config.account_id,
        AccountType::Margin,
        None,
        Rc::new(RefCell::new(cache)),
    );
    let client = AlpacaExecutionClient::new(core, &config).unwrap();
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(spread)
        .client_order_id("local".into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("1.95"))
        .build();
    order
        .apply(TestOrderEventStubs::submitted(&order, config.account_id))
        .unwrap();
    order
        .apply(TestOrderEventStubs::accepted(
            &order,
            config.account_id,
            "local-PARENT".into(),
        ))
        .unwrap();
    client.order_state().unwrap().register(&order);

    let leg = client
        .generate_startup_mass_status(None, &[long])
        .await
        .unwrap()
        .unwrap();
    assert!(!queries.try_recv().unwrap());
    assert!(queries.try_recv().is_err());
    assert!(leg.order_reports().is_empty());
    assert!(leg.fill_reports().is_empty());
    assert_eq!(leg.position_reports().len(), 1);
    assert_eq!(leg.position_reports()[&long][0].quantity, Quantity::from(1));

    let mass = client
        .generate_startup_mass_status(None, &[spread, short])
        .await
        .unwrap()
        .unwrap();
    assert!(queries.try_recv().unwrap());
    assert!(queries.try_recv().unwrap());
    assert!(queries.try_recv().is_err());
    assert_eq!(mass.order_reports().len(), 2);
    assert_eq!(
        mass.order_reports()[&VenueOrderId::from("external-PARENT")].instrument_id,
        spread
    );
    assert_eq!(mass.fill_reports().len(), 1);
    assert_eq!(
        mass.fill_reports()[&VenueOrderId::from("local-PARENT")][0].instrument_id,
        spread
    );
    assert_eq!(mass.position_reports().len(), 1);
    assert!(mass.position_reports()[&short][0].quantity.is_zero());
    server.abort();
}

#[rstest]
#[case("COMBO-OPEN", OrderSide::Buy, false)]
#[case("COMBO-CLOSE", OrderSide::Sell, true)]
fn claims_exact_signed_ratio_in_either_leg_order(
    #[case] client: &str,
    #[case] side: OrderSide,
    #[case] closing: bool,
) {
    let mut p = response(client, "new", INDEX_LEGS);
    p["legs"][1]["qty"] = json!("2");
    p["legs"][1]["ratio_qty"] = Value::Null;
    p["legs"].as_array_mut().unwrap().reverse();
    let ids = INDEX_LEGS.map(|symbol| crate::provider::instrument_id(symbol).unwrap());
    let spread = new_generic_spread_id(&[(ids[0], 1), (ids[1], -2)]).unwrap();
    let broker: BrokerOrder = serde_json::from_value(p).unwrap();
    let identity = combos::claimed_parent(&broker, &spread_claims(&[spread])).unwrap();
    assert_eq!(identity.instrument, spread);
    assert_eq!(identity.side, side);
    assert_eq!(identity.reduce_only, closing);
    let report = broker
        .to_report_for(
            "ALPACA-001".into(),
            Some(client.into()),
            0.into(),
            Some(identity),
        )
        .unwrap();
    assert_eq!(
        report.price,
        Some(Price::from(if closing { "1.25" } else { "1.95" }))
    );
    let inverse = new_generic_spread_id(&[(ids[0], -1), (ids[1], 2)]).unwrap();
    for claims in [vec![], vec![ids[0]], vec![spread, inverse]] {
        assert!(combos::claimed_parent(&broker, &spread_claims(&claims)).is_none());
    }
}

#[rstest]
#[case::multiplier(false, "matching contract units")]
#[case::settlement(true, "same expiration and settlement session")]
fn parsed_spread_still_requires_compatible_index_contracts(
    #[case] different_settlement: bool,
    #[case] error: &str,
) {
    let [first, mut second] = legs(INDEX_LEGS, AssetClass::Index);
    let InstrumentAny::OptionContract(contract) = &mut second else {
        unreachable!()
    };
    if different_settlement {
        contract.expiration_ns = "2026-11-20T14:30:00Z".parse().unwrap();
    } else {
        contract.multiplier = Quantity::from(10);
    }
    let spread = new_generic_spread_id(&[(first.id(), 1), (second.id(), -1)]).unwrap();
    let parsed = option_spread::legs(spread).unwrap();
    let e = option_spread::definition(spread, &parsed, &[&first, &second], 0.into()).unwrap_err();
    assert!(e.to_string().contains(error));
}

#[rstest]
fn roll_claim_requires_the_spread_owner_only_on_the_closing_leg() {
    let [old, new] = ROLL_LEGS.map(|symbol| crate::provider::instrument_id(symbol).unwrap());
    let spread = new_generic_spread_id(&[(old, 1), (new, -1)]).unwrap();
    let mut broker: BrokerOrder =
        serde_json::from_value(response("COMBO-ROLL", "new", ROLL_LEGS)).unwrap();
    broker.legs.as_mut().unwrap().reverse();
    let account = AccountId::from("ALPACA-001");
    let cache = spread_claims(&[spread, old]);
    let identity = combos::claimed_parent(&broker, &cache).unwrap();
    assert_eq!(identity.instrument, spread);
    assert_eq!(identity.side, OrderSide::Buy);
    assert!(!identity.reduce_only);
    combos::validate_closing_leg_claims(&broker, spread, account, &cache).unwrap();

    let mut wrong_owner = spread_claims(&[spread, new]);
    wrong_owner
        .set_external_order_claims("OTHER-001".into(), &[old])
        .unwrap();
    let error =
        combos::validate_closing_leg_claims(&broker, spread, account, &wrong_owner).unwrap_err();
    assert!(error.to_string().contains(old.symbol.as_str()));
}

#[rstest]
#[case(3)]
#[case(4)]
fn claims_butterfly_and_condor_by_all_legs(#[case] count: usize) {
    let mut parent = response("COMBO-OPEN", "new", INDEX_LEGS);
    let legs = parent["legs"].as_array_mut().unwrap();
    for (symbol, side) in [
        ("SPXW261120C07405000", "sell"),
        ("SPXW261120C07410000", "buy"),
    ]
    .into_iter()
    .take(count - 2)
    {
        let mut leg = legs[0].clone();
        leg["id"] = json!(symbol);
        leg["symbol"] = json!(symbol);
        leg["side"] = json!(side);
        leg["position_intent"] = Value::Null;
        legs.push(leg);
    }
    if count == 3 {
        legs[1]["qty"] = json!("2");
        legs[1]["ratio_qty"] = json!("2");
        legs[2]["side"] = json!("buy");
    }
    let ratios = legs
        .iter()
        .map(|leg| {
            let magnitude: i64 = leg["qty"].as_str().unwrap().parse().unwrap();
            (
                crate::provider::instrument_id(leg["symbol"].as_str().unwrap()).unwrap(),
                if leg["side"] == "buy" {
                    magnitude
                } else {
                    -magnitude
                },
            )
        })
        .collect::<Vec<_>>();
    let spread = new_generic_spread_id(&ratios).unwrap();
    let other = new_generic_spread_id(&ratios[..2]).unwrap();
    let order = serde_json::from_value(parent).unwrap();
    assert!(combos::claimed_parent(&order, &spread_claims(&[other])).is_none());
    assert_eq!(
        combos::claimed_parent(&order, &spread_claims(&[spread]))
            .unwrap()
            .instrument,
        spread
    );
}

#[rstest]
#[case("/legs/1/symbol",json!(LONG))]
#[case("/legs/1/id",json!("COMBO-OPEN-A"))]
#[case("/legs/1/ratio_qty",json!("1.5"))]
#[case("/legs/0/qty",json!("2"))]
#[case("/legs/0/position_intent",json!("sell_to_open"))]
#[case("/legs", Value::Null)]
#[case("/qty",json!("2"))]
#[case("/filled_qty",json!("1"))]
#[case("/status",json!("pending_replace"))]
#[case("/type",json!("market"))]
fn skips_unsupported_or_inconsistent_parent(#[case] pointer: &str, #[case] value: Value) {
    let mut p = response("COMBO-OPEN", "accepted", INDEX_LEGS);
    *p.pointer_mut(pointer).unwrap() = value;
    let ids = INDEX_LEGS.map(|symbol| crate::provider::instrument_id(symbol).unwrap());
    let spread = new_generic_spread_id(&[(ids[0], 1), (ids[1], -1)]).unwrap();
    assert!(
        combos::claimed_parent(
            &serde_json::from_value(p).unwrap(),
            &spread_claims(&[spread])
        )
        .is_none()
    );
}

fn update(order: &Value, event: &str) -> Message {
    Message::Text(
        json!({
            "stream": "trade_updates",
            "data": {"event": event, "timestamp": WS_TIME, "order": order}
        })
        .to_string()
        .into(),
    )
}

async fn rest_fixture(
    listener: TcpListener,
    ws: mpsc::UnboundedSender<Message>,
    symbols: [&str; 2],
    extended: bool,
    close_accepted: Arc<tokio::sync::Notify>,
) {
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut socket);
        let mut line = String::new();
        if reader.read_line(&mut line).await.unwrap() == 0 {
            continue;
        }
        let mut parts = line.split_whitespace();
        let method = parts.next().unwrap().to_string();
        let path = parts.next().unwrap().split('?').next().unwrap().to_string();
        let mut size = 0;
        loop {
            line.clear();
            reader.read_line(&mut line).await.unwrap();
            if line.trim().is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                size = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; size];
        reader.read_exact(&mut body).await.unwrap();
        let mut no_content = false;
        let payload = match (method.as_str(), path.as_str()) {
            ("GET", "/v2/account") => json!({
                "account_number": "ALPACA-TEST", "currency": "USD", "cash": "100000",
            }),
            ("GET", "/v2/account/activities") => json!([]),
            ("POST", "/v2/orders") => {
                let body: Value = serde_json::from_slice(&body).unwrap();
                let id = body["client_order_id"].as_str().unwrap();
                let mut expected = response(
                    id,
                    if id == "COMBO-OPEN" { "filled" } else { "new" },
                    symbols,
                );
                assert_eq!(body["order_class"], "mleg");
                assert_eq!(body["limit_price"], expected["limit_price"]);
                assert_eq!(body["qty"], "1");
                assert_eq!(body["type"], "limit");
                assert_eq!(body["time_in_force"], "day");
                assert_eq!(
                    body.get("extended_hours"),
                    extended.then_some(&Value::Bool(true))
                );
                assert!(body.get("symbol").is_none());
                assert!(body.get("side").is_none());
                assert!(body.get("position_intent").is_none());
                assert!(body.get("leg_position_intents").is_none());
                assert_eq!(body["legs"].as_array().unwrap().len(), 2);
                for (leg, wire) in body["legs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .zip(expected["legs"].as_array().unwrap())
                {
                    for field in ["symbol", "side", "position_intent", "ratio_qty"] {
                        assert_eq!(leg[field], wire[field]);
                    }
                }
                if id != "COMBO-CANCEL" {
                    expected["submitted_at"] = json!(SUBMITTED);
                }
                expected["updated_at"] = json!(UPDATED);
                if id == "COMBO-OPEN" {
                    // The first confirmation is already a filled REST snapshot
                    expected["filled_at"] = json!(FILLED);
                    expected["legs"][0]["filled_at"] = json!(LEG_FILLED);
                    expected["legs"][1]["filled_at"] = Value::Null;
                } else if matches!(id, "COMBO-CLOSE" | "COMBO-ROLL") {
                    ws.send(update(&expected, "new")).unwrap();
                    close_accepted.notified().await;
                    let fill = response(id, "filled", symbols);
                    ws.send(update(&fill["legs"][0], "fill")).unwrap();
                    let mut without_legs = fill.clone();
                    without_legs["legs"] = Value::Null;
                    ws.send(update(&without_legs, "fill")).unwrap();
                    ws.send(update(&fill, "fill")).unwrap();
                }
                expected
            }
            ("GET", "/v2/orders/COMBO-OPEN-PARENT") => response("COMBO-OPEN", "filled", symbols),
            ("GET", "/v2/orders/COMBO-CLOSE-PARENT") => response("COMBO-CLOSE", "filled", symbols),
            ("GET", "/v2/orders/COMBO-ROLL-PARENT") => response("COMBO-ROLL", "filled", symbols),
            ("PATCH", "/v2/orders/COMBO-CANCEL-PARENT") => {
                let body: Value = serde_json::from_slice(&body).unwrap();
                let alias = body["client_order_id"].as_str().unwrap();
                assert_eq!(
                    body,
                    json!({"limit_price": "-1.75", "client_order_id": alias})
                );
                let mut replacement = response("COMBO-CANCEL", "new", symbols);
                replacement["id"] = json!("REPLACEMENT");
                replacement["client_order_id"] = json!(alias);
                replacement["replaces"] = json!("COMBO-CANCEL-PARENT");
                replacement["limit_price"] = json!("-1.75");
                let mut predecessor = response("COMBO-CANCEL", "replaced", symbols);
                predecessor["replaced_by"] = json!("REPLACEMENT");
                ws.send(update(&predecessor, "replaced")).unwrap();
                ws.send(update(&replacement, "new")).unwrap();
                replacement
            }
            ("DELETE", "/v2/orders/REPLACEMENT") => {
                let mut canceled = response("COMBO-CANCEL", "canceled", symbols);
                canceled["id"] = json!("REPLACEMENT");
                canceled["replaces"] = json!("COMBO-CANCEL-PARENT");
                ws.send(update(&canceled, "canceled")).unwrap();
                no_content = true;
                Value::Null
            }
            path => panic!("Unexpected fixture request {path:?}"),
        };
        let answer = if no_content {
            "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_string()
        } else {
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                payload.to_string().len(),
                body = payload,
            )
        };
        reader.get_mut().write_all(answer.as_bytes()).await.unwrap();
    }
}

async fn ws_fixture(listener: TcpListener, mut updates: mpsc::UnboundedReceiver<Message>) {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut socket = accept_async(tcp).await.unwrap();
    acknowledge(&mut socket).await;
    loop {
        tokio::select! {
            Some(message) = updates.recv() => socket.send(message).await.unwrap(),
            message = socket.next() => if matches!(message, None | Some(Ok(Message::Close(_)) | Err(_))) { break; }
        }
    }
}

async fn acknowledge(socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) {
    socket.next().await.unwrap().unwrap();
    socket
        .send(Message::Text(
            r#"{"stream":"authorization","data":{"status":"authorized"}}"#.into(),
        ))
        .await
        .unwrap();
    socket.next().await.unwrap().unwrap();
    socket
        .send(Message::Text(
            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#.into(),
        ))
        .await
        .unwrap();
}

pub(super) fn combo_emitter() -> (
    ExecutionEventEmitter,
    mpsc::UnboundedReceiver<ExecutionEvent>,
) {
    let (tx, events) = mpsc::unbounded_channel();
    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TEST-001"),
        AccountId::from("ALPACA-001"),
        AccountType::Margin,
        Some(Currency::USD()),
    );
    emitter.set_sender(tx);
    (emitter, events)
}

#[rstest]
#[case::expiry_first("pending_new", "expired", OrderStatus::Expired, Some(SUBMITTED))]
#[case::expired_in_post("expired", "expired", OrderStatus::Expired, Some(TS))]
#[case::already_accepted("new", "expired", OrderStatus::Expired, Some(TS))]
#[case::rejected("pending_new", "rejected", OrderStatus::Rejected, None)]
fn combo_parent_closes_once(
    #[case] initial: &str,
    #[case] terminal: &str,
    #[case] expected: OrderStatus,
    #[case] accepted_at: Option<&str>,
) {
    let name = "COMBO-OPEN";
    let mut post: BrokerOrder =
        serde_json::from_value(response(name, initial, INDEX_LEGS)).unwrap();
    post.updated_at = Some(UPDATED.into());
    let (emitter, mut events) = combo_emitter();
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(post.spread_ids().unwrap().0)
        .client_order_id(post.client_id().unwrap())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("1.95"))
        .time_in_force(TimeInForce::Day)
        .submit(true)
        .build();
    let mut state = OrderState::default();
    state.register(&order);
    assert_eq!(order.status(), OrderStatus::Submitted);
    state.handle_combo(&post, &emitter, None).unwrap();
    assert_eq!(events.is_empty(), initial == "pending_new");
    assert_eq!(state.active_orders().is_empty(), initial == "expired");

    for event in [terminal, "new", "accepted", terminal] {
        let mut row = response(name, event, INDEX_LEGS);
        row["submitted_at"] = json!(SUBMITTED);
        let update = serde_json::from_value(json!({
            "event": event, "order": row, "timestamp": UPDATED,
        }))
        .unwrap();
        state.handle(&update, &emitter).unwrap();
    }

    let mut next_event = || {
        let ExecutionEvent::Order(event) = events.try_recv().unwrap() else {
            panic!("Expected a combo parent event");
        };
        assert_eq!(event.client_order_id(), post.client_id().unwrap());
        event
    };
    if let Some(ts) = accepted_at {
        order.apply(next_event()).unwrap();
        assert_eq!(order.status(), OrderStatus::Accepted);
        assert_eq!(order.ts_accepted(), Some(reports::timestamp(ts).unwrap()));
        assert_eq!(order.venue_order_id(), Some(post.venue_id().unwrap()));
    }
    order.apply(next_event()).unwrap();
    assert_eq!(order.status(), expected);
    assert_eq!(
        order.ts_closed(),
        Some(reports::timestamp(UPDATED).unwrap())
    );
    assert!(events.is_empty());
    assert!(state.active_orders().is_empty());
}

async fn order_event(events: &mut mpsc::UnboundedReceiver<ExecutionEvent>) -> OrderEventAny {
    timeout(Duration::from_secs(5), async {
        loop {
            if let ExecutionEvent::Order(event) = events.recv().await.unwrap() {
                return event;
            }
        }
    })
    .await
    .expect("Expected an order event")
}

#[rstest]
#[case::regular_index(INDEX_LEGS, AssetClass::Index, false)]
#[case::extended_equity(EQUITY_LEGS, AssetClass::Equity, true)]
#[case::calendar_roll(ROLL_LEGS, AssetClass::Equity, false)]
#[tokio::test]
async fn submits_and_reconciles_combo_parent_and_leg_fills_then_cancels_by_parent(
    #[case] symbols: [&'static str; 2],
    #[case] asset_class: AssetClass,
    #[case] extended: bool,
    #[values(false, true)] released: bool,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let (updates_tx, updates_rx) = mpsc::unbounded_channel();
    let close_accepted = Arc::new(tokio::sync::Notify::new());
    let rest_task = tokio::spawn(rest_fixture(
        http,
        updates_tx.clone(),
        symbols,
        extended,
        close_accepted.clone(),
    ));
    let ws_task = tokio::spawn(ws_fixture(ws, updates_rx));
    let (events_tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(events_tx);

    let trader_id = TraderId::from("TEST-001");
    let account_id = AccountId::from("ALPACA-001");
    let client_id = ClientId::from("ALPACA");
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instruments = legs(symbols, asset_class);
    let ids = instruments.each_ref().map(Instrument::id);
    let id = new_generic_spread_id(&[(ids[0], 1), (ids[1], -1)]).unwrap();
    let parsed_legs = option_spread::legs(id).unwrap();
    let spread = option_spread::definition(
        id,
        &parsed_legs,
        &instruments.iter().collect::<Vec<_>>(),
        0.into(),
    )
    .unwrap();
    assert_eq!(spread.asset_class, asset_class);
    assert_eq!(spread.multiplier, Quantity::from(100));
    assert_eq!(
        spread.expiration_ns,
        instruments[0].expiration_ns().unwrap()
    );
    for instrument in instruments.into_iter().chain([spread.into()]) {
        cache.borrow_mut().add_instrument(instrument).unwrap();
    }
    let core = ExecutionClientCore::new(
        trader_id,
        client_id,
        *ALPACA,
        OmsType::Netting,
        account_id,
        AccountType::Margin,
        Some(Currency::USD()),
        Rc::clone(&cache),
    );
    let mut client = AlpacaExecutionClient::new(core, &config).unwrap();
    let (result, _) = tokio::join!(
        client.connect(),
        common::register_account(&cache, &mut events)
    );
    result.unwrap();

    let orders: &[_] = if symbols == ROLL_LEGS {
        &[("COMBO-ROLL", OrderSide::Buy, "1.95", false, "1.80")]
    } else {
        &[
            ("COMBO-OPEN", OrderSide::Buy, "1.95", false, "1.80"),
            ("COMBO-CLOSE", OrderSide::Sell, "1.25", true, "1.30"),
            ("COMBO-CANCEL", OrderSide::Sell, "1.25", true, ""),
        ]
    };
    for &(name, side, price, reduce_only, filled) in orders {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        let mut order = builder
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(name))
            .side(side)
            .price(Price::from(price))
            .quantity(Quantity::from(1))
            .time_in_force(TimeInForce::Day)
            .reduce_only(reduce_only)
            .build();
        if released {
            let event = OrderReleasedSpec::builder()
                .trader_id(order.trader_id())
                .strategy_id(order.strategy_id())
                .instrument_id(id)
                .client_order_id(order.client_order_id())
                .build();
            order.apply(OrderEventAny::Released(event)).unwrap();
        }
        let mut cmd = SubmitOrder::from_order(
            &order,
            trader_id,
            Some(client_id),
            None,
            UUID4::new(),
            0.into(),
        );
        let extended_params = Params::new([("extended_hours".to_owned(), json!(true))].into());
        if name == "COMBO-ROLL" {
            cmd.params = Some(Params::new(
                [(
                    "leg_position_intents".to_owned(),
                    json!({ (symbols[1]): "sell_to_open", (symbols[0]): "buy_to_close" }),
                )]
                .into(),
            ));
        } else if extended {
            cmd.params = Some(extended_params);
        } else {
            let error = client
                .submit_request(&order, Some(&extended_params))
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("index option spreads require regular hours")
            );
        }
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client_id), false)
            .unwrap();
        let before_submit = now();
        client.submit_order(cmd).unwrap();
        assert!(matches!(
            order_event(&mut events).await,
            OrderEventAny::Submitted(_)
        ));
        let OrderEventAny::Accepted(accepted) = order_event(&mut events).await else {
            panic!("Expected combo acceptance");
        };
        let expected_time = match name {
            "COMBO-OPEN" => SUBMITTED,
            "COMBO-CLOSE" | "COMBO-ROLL" => WS_TIME,
            _ => TS,
        };
        assert_eq!(
            accepted.ts_event,
            reports::timestamp(expected_time).unwrap()
        );
        assert!((before_submit..=now()).contains(&accepted.ts_init));
        if matches!(name, "COMBO-CLOSE" | "COMBO-ROLL") {
            close_accepted.notify_one();
        } else if name == "COMBO-OPEN" {
            let replay = response(name, "filled", symbols);
            updates_tx.send(update(&replay["legs"][0], "fill")).unwrap();
            updates_tx.send(update(&replay, "fill")).unwrap();
        }
        let venue_id = accepted.venue_order_id;
        assert_eq!(venue_id.as_str(), format!("{name}-PARENT"));
        if filled.is_empty() {
            client
                .modify_order(ModifyOrder::new(
                    trader_id,
                    Some(client_id),
                    order.strategy_id(),
                    id,
                    order.client_order_id(),
                    Some(venue_id),
                    None,
                    Some(Price::from("1.75")),
                    None,
                    UUID4::new(),
                    0.into(),
                    None,
                    None,
                ))
                .unwrap();
            let OrderEventAny::Updated(updated) = order_event(&mut events).await else {
                panic!("Expected one combo parent update");
            };
            assert_eq!(updated.price, Some(Price::from("1.75")));
            assert_eq!(updated.client_order_id, order.client_order_id());
            assert_eq!(updated.venue_order_id, Some("REPLACEMENT".into()));
            client
                .cancel_order(CancelOrder::new(
                    trader_id,
                    Some(client_id),
                    order.strategy_id(),
                    id,
                    order.client_order_id(),
                    None,
                    UUID4::new(),
                    0.into(),
                    None,
                    None,
                ))
                .unwrap();
            assert!(matches!(
                order_event(&mut events).await,
                OrderEventAny::Canceled(_)
            ));
            continue;
        }
        for (index, leg_id) in ids.into_iter().enumerate() {
            let OrderEventAny::Filled(fill) = order_event(&mut events).await else {
                panic!("Expected combo leg fill");
            };
            if name == "COMBO-OPEN" {
                let expected = if index == 0 { LEG_FILLED } else { FILLED };
                assert_eq!(fill.ts_event, reports::timestamp(expected).unwrap());
            }
            assert_eq!(fill.instrument_id, leg_id);
            assert_eq!(fill.strategy_id, order.strategy_id());
            assert_eq!(fill.account_id, account_id);
            assert_eq!(fill.last_qty, Quantity::from(1));
            let prices = if reduce_only {
                ["25.30", "24.00"]
            } else {
                ["24.50", "22.70"]
            };
            assert_eq!(fill.last_px, Price::from(prices[index]));
            let suffix = ["A", "B"][index];
            assert_eq!(
                fill.venue_order_id.as_str(),
                format!("{name}-{suffix}-LEG-1")
            );
            assert_eq!(
                fill.client_order_id.as_str(),
                format!("{name}-LEG-{}", leg_id.symbol)
            );
            assert_eq!(fill.order_side == side, index == 0);
        }
        let OrderEventAny::Filled(fill) = order_event(&mut events).await else {
            panic!("Expected combo parent fill");
        };
        if name == "COMBO-OPEN" {
            assert_eq!(fill.ts_event, reports::timestamp(FILLED).unwrap());
        }
        assert_eq!(fill.instrument_id, id);
        assert_eq!(fill.client_order_id, order.client_order_id());
        assert_eq!(fill.last_qty, Quantity::from(1));
        assert_eq!(fill.venue_order_id, venue_id);
        assert_eq!(fill.last_px, Price::from(filled));
        assert_eq!(fill.order_side, side);
        let reports = client
            .generate_fill_reports(GenerateFillReports::new(
                UUID4::new(),
                0.into(),
                Some(id),
                Some(venue_id),
                None,
                None,
                None,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].trade_id, fill.trade_id);
        assert_eq!(reports[0].last_px, fill.last_px);
        let report = client
            .order_state()
            .unwrap()
            .order_report(
                &serde_json::from_value(response(name, "filled", symbols)).unwrap(),
                account_id,
                None,
                0.into(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(report.order_status, OrderStatus::Filled);
        assert_eq!(report.venue_order_id, venue_id);
        assert_eq!(report.client_order_id, Some(order.client_order_id()));
        assert_eq!(report.price, order.price());
        assert_eq!(report.reduce_only, reduce_only);
    }
    let (side, tick) = (OrderSide::Buy, Price::from("25.50"));
    let single = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(ids[0])
        .side(side)
        .price(tick)
        .quantity(Quantity::from(1))
        .time_in_force(TimeInForce::Day)
        .build();
    assert_eq!(
        client.submit_request(&single, None).unwrap()["symbol"],
        symbols[0]
    );
    let params = serde_json::from_value(json!({"extended_hours": true})).unwrap();
    assert_eq!(
        client.submit_request(&single, Some(&params)).is_ok(),
        asset_class == AssetClass::Equity
    );

    client.disconnect().await.unwrap();
    assert!(events.try_recv().is_err());
    rest_task.abort();
    ws_task.abort();
}

#[rstest]
#[case::stream_fill(false)]
#[case::reconnect_snapshot(true)]
#[tokio::test]
async fn superseded_combo_lookup_does_not_publish_fills(#[case] reconciliation: bool) {
    timeout(
        Duration::from_secs(15),
        Box::pin(exercise_superseded_lookup(reconciliation)),
    )
    .await
    .expect("Alpaca combo recovery did not finish");
}

async fn exercise_superseded_lookup(reconciliation: bool) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_url = format!("http://{}", http.local_addr().unwrap());
    let ws_url = format!("ws://{}", ws.local_addr().unwrap());
    let name = "COMBO-OPEN";
    let fill = response(name, "filled", INDEX_LEGS);
    let mut incomplete = fill.clone();
    incomplete["legs"] = Value::Null;
    let frame = |order: &Value| {
        Message::text(
            json!({"stream":"trade_updates","data":{
                "event":"fill","order":order,"timestamp":TS,"qty":"1","price":"1.80"
            }})
            .to_string(),
        )
    };
    let reject = Message::text(
        json!({"stream":"trade_updates","data":{
            "event":"order_cancel_rejected","order":incomplete,"timestamp":TS
        }})
        .to_string(),
    );
    let sparse = frame(&incomplete);
    let complete = frame(&fill);
    let (lookups, mut pending) = mpsc::unbounded_channel();
    let server = Router::new()
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number": "ALPACA-TEST", "currency": "USD", "cash": "100000"}))
            }),
        )
        .route("/v2/orders", get(async move || Json(json!([incomplete]))))
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        )
        .route(
            "/v2/orders/COMBO-OPEN-PARENT",
            get(async move || {
                let (release, wait) = oneshot::channel();
                lookups.send(release).unwrap();
                wait.await.unwrap();
                Json(fill.clone())
            }),
        );
    let rest_task = tokio::spawn(axum::serve(http, server).into_future());

    let control = SocketControl::new("ALPACA".into(), Some(*ALPACA), "alpaca-user-streams");
    let (session, mut original) =
        tokio::join!(Session::connect(ws_url, Vec::new(), None, control), async {
            accept_async(ws.accept().await.unwrap().0).await.unwrap()
        },);
    let (session, mut epochs) = session.unwrap();
    let epoch = session.socket.connection_epoch();
    session.mark_ready(epoch);

    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(rest_url)
        .build();
    let http = AlpacaHttpClient::for_execution(&config).unwrap();
    let (emitter, mut events) = combo_emitter();
    let leg_ids = [LONG, SHORT].map(|symbol| crate::provider::instrument_id(symbol).unwrap());
    let spread = new_generic_spread_id(&[(leg_ids[0], 1), (leg_ids[1], -1)]).unwrap();
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(spread)
        .client_order_id(ClientOrderId::from(name))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("1.95"))
        .build();
    let ts = reports::timestamp(TS).unwrap();
    let mut state = OrderState::default();
    state.register(&order);
    state
        .handle_combo(
            &serde_json::from_value(response(name, "new", INDEX_LEGS)).unwrap(),
            &emitter,
            Some(ts),
        )
        .unwrap();
    assert!(matches!(
        order_event(&mut events).await,
        OrderEventAny::Accepted(_)
    ));

    let task = Arc::new(StreamTask {
        session,
        http,
        emitter,
        account_type: AccountType::Margin,
        state: Arc::new(Mutex::new(state)),
        accounts: Arc::new(AccountSnapshots::default()),
    });
    let runner = Arc::clone(&task);
    let (settle, mut recovered) = watch::channel(epoch);
    let consumer = tokio::spawn(async move {
        let (dirty, _requests) = mpsc::channel(1);
        runner.run_session(&mut epochs, ts, &dirty, &settle).await
    });

    if reconciliation {
        drop(original);
        original = accept_async(ws.accept().await.unwrap().0).await.unwrap();
        acknowledge(&mut original).await;
    } else {
        original.send(sparse.clone()).await.unwrap();
    }
    let old = pending.recv().await.unwrap();
    original.send(sparse.clone()).await.unwrap();
    let other = json!({"id":"INDEPENDENT","client_order_id":"INDEPENDENT","symbol":"SPY",
        "asset_class":"us_equity","type":"market","side":"buy","time_in_force":"day",
        "qty":"1","status":"filled","filled_qty":"1","created_at":TS});
    let independent = OrderTestBuilder::new(OrderType::Market)
        .instrument_id("SPY.ALPACA".into())
        .client_order_id("INDEPENDENT".into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .build();
    lock_state(&task.state).unwrap().register(&independent);
    original.send(frame(&other)).await.unwrap();
    assert!(matches!(
        order_event(&mut events).await,
        OrderEventAny::Accepted(_)
    ));
    assert!(
        matches!(order_event(&mut events).await, OrderEventAny::Filled(fill)
        if fill.client_order_id == independent.client_order_id())
    );
    assert!(pending.try_recv().is_err());

    drop(original);
    let mut current = accept_async(ws.accept().await.unwrap().0).await.unwrap();
    // The transport has changed even if the old REST request has not seen cancellation yet.
    let _ = old.send(());
    acknowledge(&mut current).await;
    let release = pending.recv().await.unwrap();
    assert!(events.try_recv().is_err());
    assert_eq!(lock_state(&task.state).unwrap().active_orders().len(), 1);
    assert!(!task.session.is_ready());
    current.send(reject).await.unwrap();
    let mut barrier = other.clone();
    barrier["client_order_id"] = json!("QUEUE-BARRIER");
    barrier["id"] = json!("QUEUE-BARRIER");
    current.send(frame(&barrier)).await.unwrap();
    assert!(matches!(events.recv().await.unwrap(),
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, _))
        if report.venue_order_id.as_str() == "QUEUE-BARRIER"));
    if reconciliation {
        // The current stream supplies all legs while the shared REST read is held.
        current.send(complete.clone()).await.unwrap();
        recovered.changed().await.unwrap();
        let _ = release.send(());
    } else {
        release.send(()).unwrap();
        recovered.changed().await.unwrap();
    }
    assert!(task.session.is_ready());
    for instrument in leg_ids.into_iter().chain([spread]) {
        assert!(
            matches!(order_event(&mut events).await, OrderEventAny::Filled(fill)
            if fill.instrument_id == instrument && fill.last_qty == Quantity::from(1))
        );
    }
    assert!(matches!(
        order_event(&mut events).await,
        OrderEventAny::CancelRejected(_)
    ));
    assert!(matches!(
        events.try_recv().unwrap(),
        ExecutionEvent::Account(_)
    ));
    assert!(events.try_recv().is_err());
    assert!(lock_state(&task.state).unwrap().active_orders().is_empty());
    consumer.abort();
    task.session.disconnect().await;
    rest_task.abort();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum QueuedFill {
    MissingLegs,
    ComboTimeout,
    Stock,
    Late,
    DeliveryFailed,
}

struct RecoveryFixture {
    task: StreamTask,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    _peer: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    http_timeout_secs: u64,
    tx: mpsc::UnboundedSender<(u64, nautilus_network::Message)>,
}

impl RecoveryFixture {
    async fn start(
        app: Router,
        orders: &[(InstrumentId, &Value)],
    ) -> (
        Self,
        StreamReceiver,
        mpsc::UnboundedReceiver<ExecutionEvent>,
    ) {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = AlpacaExecutionClientConfig::builder()
            .api_key("fixture-key".into())
            .api_secret("fixture-secret".into())
            .base_url_http(format!("http://{}", http.local_addr().unwrap()))
            .build();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", ws.local_addr().unwrap());
        let control = SocketControl::new("ALPACA".into(), Some(*ALPACA), "alpaca-user-streams");
        let (session, _peer) =
            tokio::join!(Session::connect(url, Vec::new(), None, control), async {
                accept_async(ws.accept().await.unwrap().0).await.unwrap()
            });
        let (session, _frames) = session.unwrap();
        let (emitter, events) = combo_emitter();
        let mut state = OrderState::default();
        let mut snapshot = Vec::new();

        for &(instrument, value) in orders {
            let row: BrokerOrder = serde_json::from_value(value.clone()).unwrap();
            let mut order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .client_order_id(row.client_id().unwrap())
                .side(OrderSide::Buy)
                .quantity(Quantity::from_decimal(row.qty.unwrap()).unwrap())
                .price(Price::from_decimal(row.limit_price.unwrap()).unwrap())
                .build();
            order
                .apply(TestOrderEventStubs::submitted(&order, config.account_id))
                .unwrap();
            order
                .apply(TestOrderEventStubs::accepted(
                    &order,
                    config.account_id,
                    row.venue_id().unwrap(),
                ))
                .unwrap();
            state.register(&order);

            let mut flat = value.clone();
            flat["legs"] = Value::Null;
            snapshot.push(flat);
        }
        let app = app
            .route(
                "/v2/account",
                get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
            )
            .route("/v2/orders", get(async move || Json(snapshot.clone())));

        let server = tokio::spawn(axum::serve(http, app).into_future());
        let task = StreamTask {
            session,
            http: AlpacaHttpClient::for_execution(&config).unwrap(),
            emitter,
            account_type: AccountType::Margin,
            state: Arc::new(Mutex::new(state)),
            accounts: Arc::new(AccountSnapshots::default()),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let fixture = Self {
            task,
            server,
            _peer,
            http_timeout_secs: config.http_timeout_secs,
            tx,
        };
        fixture.send(nautilus_network::RECONNECTED);
        fixture.send(r#"{"stream":"authorization","data":{"status":"authorized"}}"#);
        fixture.send(r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#);
        (fixture, rx, events)
    }

    fn send(&self, text: &str) {
        let epoch = self.task.session.socket.connection_epoch();
        self.tx
            .send((epoch, nautilus_network::Message::text(text)))
            .unwrap();
    }

    fn fill(&self, event: &str, order: &Value, timestamp: &str, price: &str) {
        self.send(
            &json!({"stream":"trade_updates","data":{
                "event":event, "order":order, "timestamp":timestamp, "qty":"1", "price":price,
            }})
            .to_string(),
        );
    }

    async fn stop(&self) {
        self.task.session.disconnect().await;
        self.server.abort();
    }
}

fn recovery_routes(
    mut incomplete: Value,
    started: mpsc::UnboundedSender<()>,
    case: QueuedFill,
) -> Router {
    incomplete["legs"] = Value::Null;
    let blocked = started.clone();
    Router::new()
        .route(
            "/v2/orders/COMBO-OPEN-PARENT",
            get(async move || {
                blocked.send(()).unwrap();

                if case == QueuedFill::ComboTimeout {
                    std::future::pending::<()>().await;
                }
                Json(incomplete.clone())
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if q.contains_key("order_id") {
                    started.send(()).unwrap();
                    std::future::pending::<()>().await;
                }
                Json(json!([]))
            }),
        )
}

#[rstest]
#[case::third_incomplete_combo_lookup(QueuedFill::MissingLegs)]
#[case::required_combo_lookup_timeout(QueuedFill::ComboTimeout)]
#[case::single_leg_deadline(QueuedFill::Stock)]
#[case::after_queue_snapshot(QueuedFill::Late)]
#[case::closed_event_channel(QueuedFill::DeliveryFailed)]
#[tokio::test]
async fn reconnect_checks_queued_fills_before_finishing(#[case] case: QueuedFill) {
    let legs = INDEX_LEGS.map(|symbol| crate::provider::instrument_id(symbol).unwrap());
    let spread = new_generic_spread_id(&[(legs[0], 1), (legs[1], -1)]).unwrap();
    let combo = matches!(case, QueuedFill::MissingLegs | QueuedFill::ComboTimeout);
    let (instrument, fill) = if combo {
        (spread, response("COMBO-OPEN", "filled", INDEX_LEGS))
    } else {
        (
            "SPY.ALPACA".into(),
            json!({
                "id":"SPY-ORDER", "client_order_id":"SPY-BUY", "symbol":"SPY", "asset_class":"us_equity",
                "type":"limit", "side":"buy", "time_in_force":"day", "qty":"1", "limit_price":"650.00",
                "status":"filled", "filled_qty":"1", "filled_avg_price":"649.95",
                "created_at":TS, "filled_at":TS,
            }),
        )
    };
    let (started, mut lookup) = mpsc::unbounded_channel();
    let app = recovery_routes(fill.clone(), started, case);
    let (fixture, mut rx, mut events) = RecoveryFixture::start(app, &[(instrument, &fill)]).await;
    let task = &fixture.task;
    let epoch = task.session.socket.connection_epoch();
    let (dirty, _requests) = mpsc::channel(1);
    let (settle, recovered) = watch::channel(epoch);
    let mut run =
        Box::pin(task.run_session(&mut rx, reports::timestamp(TS).unwrap(), &dirty, &settle));
    let lookups = if case == QueuedFill::MissingLegs {
        3
    } else {
        1
    };

    for _ in 0..lookups {
        tokio::select! {
            biased;
            result = timeout(Duration::from_secs(5), lookup.recv()) => result.unwrap().unwrap(),
            result = &mut run => panic!("Unexpected recovery result: {result:?}"),
        }
    }
    assert!(!task.session.is_ready());

    if !combo {
        assert!(matches!(events.try_recv(), Ok(ExecutionEvent::Account(_))));
    }

    if case == QueuedFill::DeliveryFailed {
        events.close();
    }
    let price = fill["filled_avg_price"].as_str().unwrap();
    let trade = || fixture.fill("fill", &fill, TS, price);

    // Keep the consumer unpolled while the last REST response or timer and the queue become ready.
    tokio::time::pause();

    if case == QueuedFill::Late {
        // The consumer yields partway through this batch. Later arrivals must not extend it.
        for _ in 0..256 {
            fixture
                .tx
                .send((epoch, nautilus_network::Message::pong(Vec::new())))
                .unwrap();
        }
    } else {
        trade();
        trade();
    }
    let seconds = match case {
        QueuedFill::MissingLegs => 1,
        QueuedFill::ComboTimeout => fixture.http_timeout_secs + 1,
        _ => 31,
    };
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    tokio::time::resume();

    match case {
        QueuedFill::Late => {
            assert!(futures_util::poll!(&mut run).is_pending());
            trade();
            let e = timeout(Duration::from_secs(2), &mut run)
                .await
                .unwrap()
                .unwrap_err();
            assert!(e.to_string().contains("fill recovery timed out"));
            drop(run);
            assert_eq!(rx.len(), 1);
        }
        QueuedFill::DeliveryFailed => {
            let e = timeout(Duration::from_secs(2), &mut run)
                .await
                .unwrap()
                .unwrap_err();
            assert!(format!("{e:#}").contains("Failed to send execution report"));
        }
        QueuedFill::Stock | QueuedFill::MissingLegs | QueuedFill::ComboTimeout => {
            let result = futures_util::poll!(&mut run);
            assert!(result.is_pending(), "{result:?}");

            if combo {
                for id in legs.into_iter().chain([spread]) {
                    let Ok(ExecutionEvent::Order(OrderEventAny::Filled(f))) = events.try_recv()
                    else {
                        panic!("Missing fill for {id}")
                    };
                    assert_eq!(f.instrument_id, id);
                    assert_eq!(f.last_qty, Quantity::from(1));
                }
                assert!(matches!(events.try_recv(), Ok(ExecutionEvent::Account(_))));
            } else {
                let Ok(ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills))) =
                    events.try_recv()
                else {
                    panic!("Missing stock execution")
                };
                assert_eq!(report.order_status, OrderStatus::Filled);
                assert_eq!(fills.len(), 1);
                assert_eq!(fills[0].last_px, Price::from("649.95"));
                assert_eq!(fills[0].last_qty, Quantity::from(1));
            }
        }
    }
    let ready = combo || case == QueuedFill::Stock;
    assert_eq!(task.session.is_ready(), ready);
    assert_eq!(recovered.has_changed().unwrap(), ready);
    assert!(lookup.try_recv().is_err());
    assert!(events.try_recv().is_err());
    fixture.stop().await;
}

#[rstest]
#[case::earlier_execution_in_snapshot(true)]
#[case::earlier_execution_needs_lookup(false)]
#[tokio::test]
async fn reconnect_applies_snapshot_before_queued_partial_fill(#[case] available: bool) {
    let legs = INDEX_LEGS.map(|symbol| crate::provider::instrument_id(symbol).unwrap());
    let spread = new_generic_spread_id(&[(legs[0], 1), (legs[1], -1)]).unwrap();
    let stock = InstrumentId::from("SPY.ALPACA");
    let parent = response("COMBO-OPEN", "filled", INDEX_LEGS);
    let earlier = json!({
        "id":"SPY-ORDER", "client_order_id":"SPY-BUY", "symbol":"SPY", "asset_class":"us_equity",
        "type":"limit", "side":"buy", "time_in_force":"day", "qty":"3", "limit_price":"650.00",
        "status":"partially_filled", "filled_qty":"1", "filled_avg_price":"649.85",
        "created_at":TS, "updated_at":LEG_FILLED,
    });
    let mut later = earlier.clone();
    later["filled_qty"] = json!("2");
    later["filled_avg_price"] = json!("649.90");
    later["updated_at"] = json!(FILLED);
    let activity = |id, cum_qty, price, ts| {
        json!({
            "id":id, "order_id":"SPY-ORDER", "symbol":"SPY", "side":"buy",
            "qty":"1", "cum_qty":cum_qty, "price":price, "transaction_time":ts,
        })
    };
    let first = activity("trade-1", "1", "649.85", LEG_FILLED);
    let second = activity("trade-2", "2", "649.95", FILLED);
    let (started, mut lookup) = mpsc::unbounded_channel();
    let (targeted, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/orders/COMBO-OPEN-PARENT",
            get(async move || {
                started.send(()).unwrap();
                std::future::pending::<Json<Value>>().await
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if let Some(id) = q.get("order_id") {
                    targeted.send(id.clone()).unwrap();
                    Json(json!([first, second]))
                } else if available {
                    Json(json!([first]))
                } else {
                    Json(json!([]))
                }
            }),
        );
    let (fixture, mut rx, mut events) =
        RecoveryFixture::start(app, &[(spread, &parent), (stock, &earlier)]).await;
    let task = &fixture.task;
    let epoch = task.session.socket.connection_epoch();
    let (dirty, _requests) = mpsc::channel(1);
    let (settle, mut recovered) = watch::channel(epoch);
    let mut run =
        Box::pin(task.run_session(&mut rx, reports::timestamp(TS).unwrap(), &dirty, &settle));

    // The required combo lookup holds the completed snapshot until the first frame releases it
    tokio::select! {
        result = timeout(Duration::from_secs(5), lookup.recv()) => result.unwrap().unwrap(),
        result = &mut run => panic!("Unexpected recovery result: {result:?}"),
    }
    fixture.fill("fill", &parent, TS, "1.80");
    fixture.fill("partial_fill", &later, FILLED, "649.95");
    tokio::select! {
        result = timeout(Duration::from_secs(5), recovered.changed()) => result.unwrap().unwrap(),
        result = &mut run => panic!("Unexpected recovery result: {result:?}"),
    }

    assert!(task.session.is_ready());
    assert_eq!(
        reads.try_recv().ok().as_deref(),
        (!available).then_some("SPY-ORDER")
    );
    assert!(reads.is_empty());

    let mut trades = Vec::new();

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Order(OrderEventAny::Filled(f)) if f.instrument_id == stock => {
                trades.push((f.ts_event, f.last_qty, f.last_px));
            }
            ExecutionEvent::Report(ExecutionReport::Fill(f)) => {
                trades.push((f.ts_event, f.last_qty, f.last_px));
            }
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) => {
                trades.extend(fills.iter().map(|f| (f.ts_event, f.last_qty, f.last_px)));
            }
            _ => {}
        }
    }

    if !available {
        // A delayed activity can arrive after the stream execution
        trades.sort_unstable_by_key(|trade| trade.0);
    }
    let executed = |ts, px| {
        (
            reports::timestamp(ts).unwrap(),
            Quantity::from(1),
            Price::from(px),
        )
    };
    assert_eq!(
        trades,
        [executed(LEG_FILLED, "649.85"), executed(FILLED, "649.95")]
    );
    fixture.stop().await;
}
