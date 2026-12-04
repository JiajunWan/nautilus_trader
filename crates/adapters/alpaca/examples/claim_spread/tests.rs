// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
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
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use axum::{
    Json, Router,
    extract::{Path, Query},
    http::StatusCode,
    routing::get,
};
use futures_util::{SinkExt, StreamExt};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{enums::OrderSide, types::Quantity};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc},
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use super::*;

const LONG: &str = "SPY261218C00650000";
const SHORT: &str = "SPY261218C00655000";
const CLIENT: &str = "MANUAL-PARENT";
const VENUE: &str = "167f185b-7880-44dd-a04e-1bd276794782";

fn parent(status: &str, closing: bool) -> Value {
    let t = get_atomic_clock_realtime().get_time_ns().to_rfc3339();
    let filled = status == "filled";
    let leg = |symbol, side, intent, price| {
        json!({
            "id":format!("leg-{symbol}"), "client_order_id":format!("broker-{symbol}"),"symbol":symbol,
            "side":side, "position_intent":intent,"type":"limit","time_in_force":"day","asset_class":"us_option","order_class":"mleg",
            "qty":"1","ratio_qty":"1","status":status,"filled_qty":if filled {"1"} else {"0"},
            "filled_avg_price":filled.then_some(price),"filled_at":filled.then_some(&t),"created_at":t
        })
    };
    json!({"id":VENUE,"client_order_id":CLIENT,"symbol":null,"side":null,"asset_class":null,"order_class":"mleg",
    "qty":"1","type":"limit","time_in_force":"day","limit_price":if closing {"-0.45"} else {"0.45"},"status":status,
    "filled_qty":if filled {"1"} else {"0"},"filled_avg_price":filled.then_some(if closing {"-0.40"} else {"0.40"}),"filled_at":filled.then_some(&t),
    "created_at":t,"legs":if closing {
        [leg(SHORT,"buy","buy_to_close","1.40"),leg(LONG,"sell","sell_to_close","1.80")]
    } else {
        [leg(SHORT,"sell","sell_to_open","1.40"),leg(LONG,"buy","buy_to_open","1.80")]
    }})
}

async fn contract(Path(symbol): Path<String>) -> Json<Value> {
    let strike = if symbol == LONG { "650" } else { "655" };
    Json(json!({
        "symbol":symbol, "root_symbol":"SPY", "underlying_symbol":"SPY",
        "expiration_date":"2026-12-18", "type":"call", "style":"american", "strike_price":strike,
        "size":"100", "multiplier":"100", "status":"active", "tradable":true,
        "deliverables":[{"type":"equity", "symbol":"SPY", "amount":"100",
            "allocation_percentage":"100", "settlement_method":"DTC", "delayed_settlement":false}]
    }))
}

async fn authenticate(ws: &TcpListener) -> WebSocketStream<TcpStream> {
    let mut socket = accept_async(ws.accept().await.unwrap().0).await.unwrap();
    for (action, ack) in [
        (
            "auth",
            json!({"stream":"authorization","data":{"status":"authorized"}}),
        ),
        (
            "listen",
            json!({"stream":"listening","data":{"streams":["trade_updates"]}}),
        ),
    ] {
        let m = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&m.into_data()).unwrap()["action"],
            action
        );
        socket.send(Message::text(ack.to_string())).await.unwrap();
    }
    socket
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Cancel,
    Fill,
    ReconnectFill,
    RegistrationFill,
    TransientDefinitionFailure,
    MissingDefinition,
    ClosingWithLegClaims,
    ClosingWithoutLegClaims,
    UnrelatedComboCanceled,
}

#[rstest]
#[case::cancel(Outcome::Cancel)]
#[case::fill_during_cancel(Outcome::Fill)]
#[case::fill_during_disconnect(Outcome::ReconnectFill)]
#[case::fill_before_stream_tracking(Outcome::RegistrationFill)]
#[case::transient_leg_definition_failure(Outcome::TransientDefinitionFailure)]
#[case::missing_leg_definition(Outcome::MissingDefinition)]
#[case::closing_with_leg_claims(Outcome::ClosingWithLegClaims)]
#[case::closing_without_leg_claims(Outcome::ClosingWithoutLegClaims)]
#[case::unrelated_combo_canceled(Outcome::UnrelatedComboCanceled)]
#[tokio::test]
async fn fresh_node_claims_an_existing_parent(#[case] outcome: Outcome) {
    let unrelated_canceled = matches!(outcome, Outcome::UnrelatedComboCanceled);
    let fills = !matches!(
        outcome,
        Outcome::Cancel | Outcome::TransientDefinitionFailure | Outcome::UnrelatedComboCanceled
    );
    let transient_definition_failure = matches!(outcome, Outcome::TransientDefinitionFailure);
    let missing_definition = matches!(outcome, Outcome::MissingDefinition);
    let closing = matches!(
        outcome,
        Outcome::ClosingWithLegClaims | Outcome::ClosingWithoutLegClaims
    );
    let missing_leg_claim = matches!(outcome, Outcome::ClosingWithoutLegClaims);
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = AlpacaExecutionClientConfig::builder()
        .api_key("fixture".into())
        .api_secret("fixture".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let (cancel, mut cancels) = mpsc::unbounded_channel();
    let posts = Arc::new(AtomicUsize::new(0));
    let submitted = posts.clone();
    let filled_offline = Arc::new(AtomicBool::new(false));
    let list_filled = filled_offline.clone();
    let lookup_filled = filled_offline.clone();
    let registered = Arc::new(Notify::new());
    let notify = registered.clone();
    let details_read = Arc::new(AtomicUsize::new(0));
    let detail_count = details_read.clone();
    let nested_reads = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let snapshot_reads = Arc::clone(&nested_reads);
    let definition_reads = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let contract_reads = Arc::clone(&definition_reads);
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number":"TEST", "currency":"USD", "cash":"10000"}))
            }),
        )
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        )
        .route("/v2/positions", get(move || async move {
            Json(if closing {json!([
                {"asset_class":"us_option","symbol":LONG,"qty":"1","side":"long","avg_entry_price":"1.90"},
                {"asset_class":"us_option","symbol":SHORT,"qty":"-1","side":"short","avg_entry_price":"1.35"}
            ])} else {json!([])})
        }))
        .route(
            "/v2/options/contracts/{symbol}",
            get(move |path: Path<String>| {
                let index = usize::from(path.0 != LONG);
                let attempt = contract_reads[index].fetch_add(1, Ordering::SeqCst);
                async move {
                    if index == 0 && missing_definition {
                        return Err(StatusCode::NOT_FOUND);
                    }
                    if index == 0 && transient_definition_failure && attempt == 0 {
                        return Err(StatusCode::SERVICE_UNAVAILABLE);
                    }
                    Ok(contract(path).await)
                }
            }),
        )
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let snapshot_reads = Arc::clone(&snapshot_reads);
                let filled = list_filled.load(Ordering::SeqCst);
                async move {
                    if filled && q["status"] == "open" {
                        return Json(json!([]));
                    }
                    let mut p = parent(if filled { "filled" } else { "new" }, closing);
                    let nested = q.get("nested").map(String::as_str) == Some("true");
                    if !nested {
                        p["legs"] = Value::Null;
                    }
                    let option_only = q["asset_class"] == "us_option";
                    if nested {
                        snapshot_reads[usize::from(option_only)].fetch_add(1, Ordering::SeqCst);
                    }
                    if unrelated_canceled && !(nested && option_only) {
                        let mut other = parent("new", false);
                        other["id"] = json!("b25f420a-6c67-45f5-8bbe-2235dce5d1da");
                        other["client_order_id"] = json!("UNRELATED-QQQ");
                        for leg in other["legs"].as_array_mut().unwrap() {
                            leg["symbol"] = json!(leg["symbol"].as_str().unwrap().replace("SPY", "QQQ"));
                        }
                        if !nested {
                            other["legs"] = Value::Null;
                        }
                        return Json(json!([p, other]));
                    }
                    Json(json!([p]))
                }
            })
            .post(move || async move {
                submitted.fetch_add(1, Ordering::SeqCst);
                StatusCode::BAD_REQUEST
            }),
        )
        .route(
            "/v2/orders/{uuid}",
            get(
                move |Path(id): Path<String>, Query(q): Query<HashMap<String, String>>| {
                    assert_eq!(id, VENUE);
                    assert_eq!(q["nested"], "true");
                    let reads = detail_count.fetch_add(1, Ordering::SeqCst);
                    let during_registration = matches!(outcome, Outcome::RegistrationFill);
                    let mut p = parent(
                        if during_registration || lookup_filled.load(Ordering::SeqCst) {
                            "filled"
                        } else {
                            "new"
                        },
                        closing,
                    );
                    if during_registration && reads == 0 {
                        p["legs"] = Value::Null;
                    }
                    notify.notify_one();
                    async move { Json(p) }
                },
            )
            .delete(move |Path(id): Path<String>| async move {
                cancel.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let long = InstrumentId::from(format!("{LONG}.ALPACA").as_str());
    let short = InstrumentId::from(format!("{SHORT}.ALPACA").as_str());
    let spread = new_generic_spread_id(&[(long, 1), (short, -1)]).unwrap();
    let mut node = build_node(cfg, spread, CLIENT.into(), VENUE.into()).unwrap();
    if closing {
        let legs: &[_] = if missing_leg_claim {
            &[short]
        } else {
            &[long, short]
        };
        node.register_external_order_claims(StrategyId::from("CLAIM-001"), legs)
            .unwrap();
    }
    let cache = node.kernel().cache();
    assert!(cache.borrow().order(&CLIENT.into()).is_none());
    let broker = async {
        let mut socket = authenticate(&ws).await;
        if missing_definition || missing_leg_claim {
            return socket;
        }
        assert_eq!(cancels.recv().await.unwrap(), VENUE);
        if matches!(outcome, Outcome::ReconnectFill) {
            registered.notified().await;
            drop(socket);
            filled_offline.store(true, Ordering::SeqCst);
            return authenticate(&ws).await;
        }
        if matches!(outcome, Outcome::RegistrationFill) {
            return socket;
        }
        let event = if fills { "fill" } else { "canceled" };
        let p = parent(if fills { "filled" } else { "canceled" }, closing);
        let frame = json!({"stream":"trade_updates","data":{"event":event,"timestamp":p["created_at"],"order":p}});
        for _ in 0..2 {
            socket.send(Message::text(frame.to_string())).await.unwrap();
        }
        socket
    };
    let (order, _ws) = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(claim(&mut node, CLIENT.into(), VENUE.into()), broker)
    })
    .await
    .unwrap();
    assert_eq!(
        definition_reads
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst)),
        [1 + usize::from(transient_definition_failure), 1]
    );
    if missing_definition || missing_leg_claim {
        let error = format!("{:#}", order.unwrap_err());
        assert!(error.contains(VENUE), "{error}");
        assert!(error.contains(LONG), "{error}");
        let message = if missing_definition {
            "spread definition"
        } else {
            "cannot claim closing leg"
        };
        assert!(error.contains(message), "{error}");
        assert!(cache.borrow().order(&CLIENT.into()).is_none());
        assert!(cancels.try_recv().is_err());
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        server.abort();
        return;
    }
    let order = order.unwrap();
    assert_eq!(order.instrument_id(), spread);
    assert_eq!(
        order.order_side(),
        if closing {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        }
    );
    assert_eq!(order.is_reduce_only(), closing);
    assert_eq!(order.strategy_id(), StrategyId::from("CLAIM-001"));
    assert_eq!(
        order.status(),
        if fills {
            OrderStatus::Filled
        } else {
            OrderStatus::Canceled
        }
    );
    assert_eq!(order.trade_ids().len(), usize::from(fills));
    let cache = cache.borrow();
    for (leg, side) in [(long, OrderSide::Buy), (short, OrderSide::Sell)] {
        let positions = cache.positions_open(None, Some(&leg), None, None, None);
        assert_eq!(positions.len(), usize::from(fills && !closing));
        if let Some(position) = positions.first() {
            assert_eq!(position.entry, side);
            assert_eq!(position.quantity, Quantity::from(1));
            assert_eq!(position.strategy_id, order.strategy_id());
            assert_eq!(position.trade_ids.len(), 1);
        }
    }
    if matches!(outcome, Outcome::RegistrationFill) {
        assert_eq!(details_read.load(Ordering::SeqCst), 2);
    }
    // Reuse the account order read and make only one open-combo read after positions.
    assert_eq!(nested_reads[0].load(Ordering::SeqCst), 1);
    assert_eq!(nested_reads[1].load(Ordering::SeqCst), 1);
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    assert!(cancels.try_recv().is_err());
    server.abort();
}
