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

use nautilus_common::{
    actor::DataActor,
    messages::execution::{
        BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateOrderStatusReport, ModifyOrder,
    },
};
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
};
use nautilus_model::{
    events::OrderFilled,
    identifiers::{StrategyId, VenueOrderId},
};
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};

use super::*;

#[path = "cancel_all.rs"]
mod cancel_all;

#[path = "cancel_rejections.rs"]
mod rejections;

#[rstest]
#[case::submit_http("submit-http", Some("ORIGINAL"))]
#[case::submit_ws("submit-ws", Some("ORIGINAL"))]
#[case::submit_batch("submit-batch", Some("ORIGINAL"))]
#[case::submit_filled("submit-filled", None)]
#[case::submit_canceled_before_fill("submit-canceled-before-fill", None)]
#[case::replace_ws("replace-ws", Some("SUCCESSOR"))]
#[case::replace_refused("replace-refused", Some("ORIGINAL"))]
#[case::replace_rest_then_stream_rejection("replace-rest-first", Some("SUCCESSOR"))]
#[case::replace_stream_then_rest_rejection("replace-stream-first", Some("SUCCESSOR"))]
#[case::replace_query_confirmed("replace-query-confirmed", Some("SUCCESSOR"))]
#[case::replace_query_rejected("replace-query-rejected", Some("ORIGINAL"))]
#[case::replace_query_missing("replace-query-missing", Some("SUCCESSOR"))]
#[case::replace_query_unrelated("replace-query-unrelated", Some("SUCCESSOR"))]
#[case::replace_query_pending("replace-query-pending", Some("SUCCESSOR"))]
#[case::replace_query_replaced("replace-query-replaced", Some("SUCCESSOR"))]
#[case::replace_query_wrong_link("replace-query-wrong-link", Some("SUCCESSOR"))]
#[case::replace_query_wrong_symbol("replace-query-wrong-symbol", Some("SUCCESSOR"))]
#[case::replace_query_absent("replace-query-absent", Some("SUCCESSOR"))]
#[case::replace_fill_first("replace-fill-first", None)]
#[case::replace_deadline("replace-deadline", None)]
#[tokio::test]
async fn cancels_only_the_confirmed_working_order(
    #[case] scenario: &str,
    #[case] expected_target: Option<&str>,
) {
    tokio::time::timeout(
        Duration::from_secs(8),
        exercise_cancel(scenario, expected_target),
    )
    .await
    .expect("Cancel test did not finish");
}

pub(super) async fn update(socket: &mut WebSocketStream<TcpStream>, event: &str, row: &Value) {
    socket
        .send(Message::text(
            json!({
                "stream": "trade_updates",
                "data": { "event": event, "order": row, "timestamp": TS, "qty": "1", "price": "500" }
            })
            .to_string(),
        ))
        .await
        .unwrap();
}

async fn exercise_cancel(scenario: &str, expected_target: Option<&str>) {
    let (posts, mut post) = mpsc::unbounded_channel::<oneshot::Sender<Value>>();
    let (patches, mut patch) = mpsc::unbounded_channel();
    let (deletes, mut deleted) = mpsc::unbounded_channel();
    let (queries, mut queried) = mpsc::unbounded_channel::<(String, oneshot::Sender<_>)>();
    let queries_by_id = queries.clone();
    let app = Router::new()
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        )
        .route(
            "/v2/account",
            get(|| async {
                Json(json!({"account_number": "TEST", "currency": "USD", "cash": "10000"}))
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(|| async { Json(json!([])) }).post(async move || {
                let (send, receive) = oneshot::channel();
                posts.send(send).unwrap();
                Json(receive.await.unwrap())
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(
                async move |axum::extract::Path(id): axum::extract::Path<String>| {
                    let (send, receive) = oneshot::channel();
                    queries.send((id, send)).unwrap();
                    receive.await.unwrap()
                },
            )
            .patch(
                async move |axum::extract::Path(id): axum::extract::Path<String>,
                            Json(body): Json<Value>| {
                    assert_eq!(id, "ORIGINAL");
                    let (send, receive) = oneshot::channel();
                    let alias = body["client_order_id"].as_str().unwrap().to_owned();
                    patches.send((alias, send)).unwrap();
                    receive.await.unwrap()
                },
            )
            .delete(
                async move |axum::extract::Path(id): axum::extract::Path<String>| {
                    deletes.send(id).unwrap();
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .route(
            "/v2/orders:by_client_order_id",
            get(
                async move |axum::extract::Query(params): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| {
                    let (send, receive) = oneshot::channel();
                    queries_by_id
                        .send((params["client_order_id"].clone(), send))
                        .unwrap();
                    receive.await.unwrap()
                },
            ),
        );
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, mut socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let id = ClientOrderId::from("LOCAL");
    let quantity = if scenario == "submit-canceled-before-fill" {
        2
    } else {
        1
    };
    let local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(instrument)
        .client_order_id(id)
        .time_in_force(TimeInForce::Day)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(quantity))
        .price(Price::from("500.00"))
        .build();
    let strategy = local.strategy_id();
    let submit = SubmitOrder::from_order(
        &local,
        trader,
        Some(client_id),
        None,
        UUID4::new(),
        0.into(),
    );
    cache
        .borrow_mut()
        .add_order(local, None, Some(client_id), false)
        .unwrap();
    client.submit_order(submit).unwrap();
    let submit_reply = post.recv().await.unwrap();

    let mut original = order("ORIGINAL", false);
    original["qty"] = json!(quantity.to_string());
    original["client_order_id"] = json!(id.as_str());
    original["type"] = json!("limit");
    original["limit_price"] = json!("500.00");

    let command_id = UUID4::new();
    let request_cancel = |venue, cause| {
        let cancel = CancelOrder::new(
            trader,
            Some(client_id),
            strategy,
            instrument,
            id,
            venue,
            cause,
            0.into(),
            None,
            None,
        );
        if scenario == "submit-batch" {
            client
                .batch_cancel_orders(BatchCancelOrders::new(
                    trader,
                    Some(client_id),
                    strategy,
                    instrument,
                    vec![cancel],
                    UUID4::new(),
                    0.into(),
                    None,
                    None,
                ))
                .unwrap();
        } else {
            client.cancel_order(cancel).unwrap();
        }
    };
    assert!(matches!(
        events.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
    ));

    if scenario.starts_with("replace") {
        submit_reply.send(original.clone()).unwrap();
        update(&mut socket, "new", &original).await;
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
        ));
        let original_id = VenueOrderId::from("ORIGINAL");
        let modify = |price: &str, cause| {
            client
                .modify_order(ModifyOrder::new(
                    trader,
                    Some(client_id),
                    strategy,
                    instrument,
                    id,
                    Some(original_id),
                    None,
                    Some(Price::from(price)),
                    None,
                    cause,
                    0.into(),
                    None,
                    None,
                ))
                .unwrap();
        };
        let mut modify_id = UUID4::new();
        modify("499.00", modify_id);
        let (alias, reply) = patch.recv().await.unwrap();
        let refusal = || {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"message":"replace refused"})),
            )
        };
        let (alias, reply, price) =
            if matches!(scenario, "replace-rest-first" | "replace-stream-first") {
                let mut stale = original.clone();
                stale["id"] = json!("REJECTED-SUCCESSOR");
                stale["status"] = json!("rejected");
                stale["client_order_id"] = json!(alias);
                stale["replaces"] = json!("ORIGINAL");
                let (pending_reply, expected_reason) = if scenario == "replace-stream-first" {
                    update(&mut socket, "rejected", &stale).await;
                    (Some(reply), "Alpaca trade stream rejected the replace")
                } else {
                    reply.send(refusal()).unwrap();
                    (None, "replace refused")
                };

                let event = events.recv().await.unwrap();
                let ExecutionEvent::Order(OrderEventAny::ModifyRejected(rejected)) = event else {
                    panic!("Expected a modify rejection, received {event:?}");
                };

                assert_eq!(rejected.causation_id, Some(modify_id));
                assert_eq!(rejected.venue_order_id, Some(original_id));
                assert_eq!(rejected.reason.as_str(), expected_reason);

                modify_id = UUID4::new();
                modify("498.00", modify_id);
                let (current_alias, current_reply) = patch.recv().await.unwrap();
                assert_ne!(current_alias, alias);
                request_cancel(Some(original_id), command_id);
                if let Some(reply) = pending_reply {
                    reply.send(refusal()).unwrap();
                }
                update(&mut socket, "order_replace_rejected", &stale).await;
                let mut predecessor_only = original.clone();
                predecessor_only["status"] = json!("rejected");
                update(&mut socket, "order_replace_rejected", &predecessor_only).await;
                (current_alias, current_reply, "498.00")
            } else {
                request_cancel(Some(original_id), command_id);
                (alias, reply, "499.00")
            };
        assert!(
            tokio::time::timeout(Duration::from_millis(60), deleted.recv())
                .await
                .is_err()
        );

        let mut successor = original.clone();
        successor["id"] = json!("SUCCESSOR");
        successor["client_order_id"] = json!(alias);
        successor["replaces"] = json!("ORIGINAL");
        successor["limit_price"] = json!(price);
        if scenario.starts_with("replace-query-") {
            reply
                .send((StatusCode::SERVICE_UNAVAILABLE, Json(json!({}))))
                .unwrap();
            let linked = matches!(
                scenario,
                "replace-query-pending" | "replace-query-replaced" | "replace-query-wrong-link"
            );
            let mut predecessor = original.clone();
            if linked {
                predecessor["replaced_by"] = json!("SUCCESSOR");
                predecessor["status"] = json!(if scenario == "replace-query-replaced" {
                    "replaced"
                } else {
                    "pending_replace"
                });
            }
            let mut candidate = successor.clone();
            if linked {
                candidate["status"] = json!("pending_new");
            } else if matches!(
                scenario,
                "replace-query-rejected" | "replace-query-unrelated"
            ) {
                candidate["status"] = json!("rejected");
                if scenario == "replace-query-unrelated" {
                    candidate["replaces"] = json!("UNRELATED");
                }
            }
            match scenario {
                "replace-query-wrong-link" => candidate["replaces"] = json!("OTHER"),
                "replace-query-wrong-symbol" => {
                    candidate["status"] = json!("rejected");
                    candidate["symbol"] = json!("OTHER");
                }
                _ => (),
            }
            let respond = async {
                let (key, send) = queried.recv().await.unwrap();
                assert_eq!(key, "ORIGINAL");
                let absent = scenario == "replace-query-absent";
                let status = if absent {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::OK
                };
                send.send((status, Json(predecessor))).unwrap();
                let (key, send) = queried.recv().await.unwrap();
                assert_eq!(key, if linked { "SUCCESSOR" } else { alias.as_str() });
                let status = if absent || scenario == "replace-query-missing" {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::OK
                };
                send.send((status, Json(candidate))).unwrap();
            };
            if scenario == "replace-query-confirmed" {
                client
                    .query_order(QueryOrder::new(
                        trader,
                        Some(client_id),
                        strategy,
                        instrument,
                        id,
                        Some(original_id),
                        UUID4::new(),
                        0.into(),
                        None,
                        None,
                    ))
                    .unwrap();
                respond.await;
                assert!(matches!(
                    events.recv().await,
                    Some(ExecutionEvent::Order(OrderEventAny::Updated(event)))
                        if event.venue_order_id == Some(VenueOrderId::from("SUCCESSOR"))
                            && event.causation_id == Some(modify_id)
                ));
                assert!(matches!(
                    events.recv().await,
                    Some(ExecutionEvent::Report(ExecutionReport::Order(report))) if report.venue_order_id.as_str() == "SUCCESSOR"
                ));
            } else {
                let command = GenerateOrderStatusReport::new(
                    UUID4::new(),
                    0.into(),
                    Some(instrument),
                    Some(id),
                    Some(original_id),
                    None,
                    None,
                );
                assert!(client.generate_order_status_report_task(&command).is_none());
                let (report, ()) =
                    tokio::join!(client.generate_order_status_report(&command), respond);
                if matches!(
                    scenario,
                    "replace-query-wrong-link" | "replace-query-wrong-symbol"
                ) {
                    assert!(report.is_err());
                    assert!(events.try_recv().is_err());
                } else if matches!(scenario, "replace-query-replaced" | "replace-query-absent") {
                    let error = report.unwrap_err().to_string();
                    assert!(error.contains("ORIGINAL") && error.contains(id.as_str()));
                } else {
                    let report = report.unwrap().unwrap();
                    assert_eq!(report.venue_order_id, original_id);
                    assert_eq!(
                        report.order_status,
                        if linked {
                            OrderStatus::PendingUpdate
                        } else {
                            OrderStatus::Accepted
                        }
                    );
                }
                if scenario == "replace-query-rejected" {
                    assert!(matches!(
                        events.recv().await,
                        Some(ExecutionEvent::Order(OrderEventAny::ModifyRejected(event)))
                            if event.causation_id == Some(modify_id) && event.venue_order_id == Some(original_id)
                    ));
                    let mut rejected = successor.clone();
                    rejected["status"] = json!("rejected");
                    update(&mut socket, "rejected", &rejected).await;
                } else {
                    assert!(
                        tokio::time::timeout(Duration::from_millis(60), deleted.recv())
                            .await
                            .is_err()
                    );
                    update(&mut socket, "new", &successor).await;
                    assert!(matches!(
                        events.recv().await,
                        Some(ExecutionEvent::Order(OrderEventAny::Updated(event))) if event.venue_order_id == Some(VenueOrderId::from("SUCCESSOR"))
                    ));
                }
            }
            assert!(queried.try_recv().is_err());
        } else if scenario == "replace-refused" {
            reply.send(refusal()).unwrap();
        } else {
            let mut unconfirmed = successor.clone();
            unconfirmed["status"] = json!("accepted");
            reply.send((StatusCode::OK, Json(unconfirmed))).unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(60), deleted.recv())
                    .await
                    .is_err()
            );
            match scenario {
                "replace-ws" => update(&mut socket, "new", &successor).await,
                "replace-rest-first" | "replace-stream-first" => {
                    update(&mut socket, "new", &successor).await;
                    let event = events.recv().await.unwrap();
                    assert!(matches!(
                        event,
                        ExecutionEvent::Order(OrderEventAny::Updated(updated))
                            if updated.venue_order_id == Some(VenueOrderId::from("SUCCESSOR"))
                                && updated.causation_id == Some(modify_id)
                    ));
                }
                "replace-fill-first" => {
                    let mut filled = original.clone();
                    filled["status"] = json!("filled");
                    filled["filled_qty"] = json!("1");
                    update(&mut socket, "fill", &filled).await;
                    // This rejection concerns the successor, whose original is already filled.
                    successor["status"] = json!("rejected");
                    update(&mut socket, "order_replace_rejected", &successor).await;
                    assert!(matches!(
                        events.recv().await,
                        Some(ExecutionEvent::Order(OrderEventAny::Filled(fill)))
                            if fill.venue_order_id == original_id
                    ));
                }
                "replace-deadline" => {
                    let event = events.recv().await.unwrap();
                    let ExecutionEvent::Order(OrderEventAny::CancelDenied(denied)) = event else {
                        panic!("Expected a local cancel denial, received {event:?}");
                    };
                    assert_eq!(denied.causation_id, Some(command_id));
                    // A later confirmation does not revive the expired cancel intent.
                    update(&mut socket, "new", &successor).await;
                    request_cancel(Some(original_id), UUID4::new());
                    assert_eq!(deleted.recv().await.unwrap(), "SUCCESSOR");
                }
                _ => unreachable!(),
            }
        }
    } else {
        request_cancel(None, command_id);
        request_cancel(None, command_id); // Replay of the same local command
        assert!(
            tokio::time::timeout(Duration::from_millis(60), deleted.recv())
                .await
                .is_err()
        );
        match scenario {
            "submit-http" | "submit-batch" => {
                submit_reply.send(original.clone()).unwrap();
                assert_eq!(deleted.recv().await.unwrap(), "ORIGINAL");
                update(&mut socket, "new", &original).await;
                assert!(matches!(
                    events.recv().await,
                    Some(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
                ));
            }
            "submit-ws" => {
                update(&mut socket, "new", &original).await;
                assert_eq!(deleted.recv().await.unwrap(), "ORIGINAL");
                submit_reply.send(original).unwrap();
            }
            "submit-filled" => {
                let mut filled = original.clone();
                filled["status"] = json!("filled");
                filled["filled_qty"] = json!("1");
                update(&mut socket, "fill", &filled).await;
                assert!(matches!(
                    events.recv().await,
                    Some(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
                ));
                assert!(matches!(
                    events.recv().await,
                    Some(ExecutionEvent::Order(OrderEventAny::Filled(_)))
                ));
                submit_reply.send(original).unwrap();
            }
            "submit-canceled-before-fill" => {
                let mut row = original.clone();
                row["status"] = json!("pending_new");
                update(&mut socket, "pending_new", &row).await;
                row["status"] = json!("canceled");
                row["filled_qty"] = json!("1");
                update(&mut socket, "canceled", &row).await;
                assert!(matches!(
                    events.recv().await,
                    Some(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
                ));

                // The delayed POST must not release a DELETE while the fill is missing
                submit_reply.send(original).unwrap();
            }
            _ => unreachable!(),
        }
    }

    if let Some(expected) = expected_target
        && scenario != "submit-http"
        && scenario != "submit-ws"
        && scenario != "submit-batch"
    {
        assert_eq!(deleted.recv().await.unwrap(), expected);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(60), deleted.recv())
            .await
            .is_err()
    );
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::patch_first(false, false)]
#[case::stream_first(true, false)]
#[case::pending_patch(true, true)]
#[tokio::test]
async fn delayed_mass_snapshot_preserves_replacement(
    #[case] stream_first: bool,
    #[case] pending_patch: bool,
) {
    tokio::time::timeout(
        Duration::from_secs(8),
        exercise_delayed_snapshot(stream_first, pending_patch),
    )
    .await
    .expect("Delayed snapshot test did not finish");
}

async fn exercise_delayed_snapshot(stream_first: bool, pending_patch: bool) {
    use nautilus_core::UnixNanos;
    use nautilus_live::testing::ExecutionHarness;
    use nautilus_model::{
        instruments::{Equity, InstrumentAny, stubs::equity_aapl},
        orders::stubs::TestOrderEventStubs,
    };

    const UPDATED: &str = "2026-11-18T16:00:01.123456789Z";

    let mut a = order("A", false);
    a["type"] = json!("limit");
    a["qty"] = json!("2");
    a["limit_price"] = json!("500");
    let stamp = get_atomic_clock_realtime().get_time_ns().to_rfc3339();
    a["created_at"] = json!(stamp);
    a["submitted_at"] = json!(stamp);
    a["updated_at"] = json!(stamp);
    let old = a.clone();
    let armed = Arc::new(AtomicBool::new(false));
    let hold = armed.clone();
    let (paused, mut positions) = mpsc::unbounded_channel();
    let stream_confirmed = Arc::new(tokio::sync::Notify::new());
    let patch_gate = stream_confirmed.clone();
    let (patches, mut patched) = mpsc::unbounded_channel();
    let (deletes, mut deleted) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/orders", get(async move || Json(json!([old]))))
        .route(
            "/v2/account/activities/FILL",
            get(async move || {
                Json(
                    json!([{"id":"match","order_id":"A","symbol":"SPY","side":"buy",
                "qty":"1","cum_qty":"1","price":"500","transaction_time":stamp}]),
                )
            }),
        )
        .route(
            "/v2/positions",
            get(async move || {
                if hold.swap(false, Ordering::Relaxed) {
                    let (release, released) = oneshot::channel();
                    paused.send(release).unwrap();
                    released.await.unwrap();
                }
                Json(json!([]))
            }),
        )
        .route(
            "/v2/orders/{id}",
            axum::routing::patch(
                async move |axum::extract::Path(id): axum::extract::Path<String>,
                            Json(body): Json<Value>| {
                    let next = match id.as_str() {
                        "A" => "B",
                        "B" => "C",
                        _ => panic!("Unexpected PATCH target {id}"),
                    };
                    let mut successor = order(next, false);
                    successor["replaces"] = json!(id);
                    successor["client_order_id"] = body["client_order_id"].clone();
                    successor["type"] = json!("limit");
                    successor["qty"] = json!("2");
                    successor["limit_price"] = body["limit_price"].clone();
                    if id == "A" {
                        successor["updated_at"] = json!(UPDATED);
                    }
                    patches.send(successor.clone()).unwrap();
                    if id == "A" {
                        if pending_patch {
                            successor["status"] = json!("pending_new");
                        } else if stream_first {
                            patch_gate.notified().await;
                        }
                    }
                    Json(successor)
                },
            )
            .delete(
                async move |axum::extract::Path(id): axum::extract::Path<String>| {
                    deletes.send(id).unwrap();
                    StatusCode::NO_CONTENT
                },
            ),
        );
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let account = AccountId::from("ALPACA-001");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let harness = ExecutionHarness::new(
        trader,
        client_id,
        account,
        InstrumentAny::Equity(Equity {
            id: instrument,
            ..equity_aapl()
        }),
    );
    let cache = harness.cache().clone();
    let id = ClientOrderId::from("A");
    let original = VenueOrderId::from("A");
    let mut local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(instrument)
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(2))
        .price(Price::from("500"))
        .build();
    let strategy = local.strategy_id();
    local
        .apply(TestOrderEventStubs::submitted(&local, account))
        .unwrap();
    local
        .apply(TestOrderEventStubs::accepted(&local, account, original))
        .unwrap();
    cache
        .borrow_mut()
        .add_order(local, None, Some(client_id), false)
        .unwrap();
    let (mut client, mut socket, mut events, server) =
        connect(app, cache, CancellationToken::new()).await;

    let modify = |price: &str| {
        let command_id = UUID4::new();
        client
            .modify_order(ModifyOrder::new(
                trader,
                Some(client_id),
                strategy,
                instrument,
                id,
                Some(original),
                None,
                Some(Price::from(price)),
                None,
                command_id,
                0.into(),
                None,
                None,
            ))
            .unwrap();
        command_id
    };
    // The order and its fill have been read before the positions response completes the mass snapshot.
    armed.store(true, Ordering::Relaxed);
    let replace = async {
        let release = positions.recv().await.unwrap();
        let before_replace = get_atomic_clock_realtime().get_time_ns();
        let command_id = modify("499");
        let b = patched.recv().await.unwrap();
        assert_eq!(b["replaces"], "A");
        if stream_first {
            update(&mut socket, "new", &b).await;
        }
        let Some(ExecutionEvent::Order(OrderEventAny::Updated(ev))) = events.recv().await else {
            panic!("Expected replacement confirmation");
        };
        let expected: UnixNanos = if stream_first { TS } else { UPDATED }.parse().unwrap();
        assert_eq!(ev.causation_id, Some(command_id));
        assert_eq!(ev.ts_event, expected);
        assert!((before_replace..=get_atomic_clock_realtime().get_time_ns()).contains(&ev.ts_init));
        stream_confirmed.notify_one();
        assert_eq!(ev.venue_order_id, Some("B".into()));
        update(&mut socket, "new", &b).await;
        harness
            .exec_engine()
            .borrow_mut()
            .process(&OrderEventAny::Updated(ev));
        release.send(()).unwrap();
    };
    let (mass, ()) = tokio::join!(client.generate_mass_status(Some(3)), replace);
    let mass = mass.unwrap().unwrap();
    assert!(mass.reports_complete());
    assert!(!mass.order_reports().contains_key(&original));
    let fills = mass.fill_reports();
    let [fill] = fills[&original].as_slice() else {
        panic!("Expected one predecessor fill");
    };
    assert_eq!(fill.client_order_id, Some(id));
    assert_eq!(fill.venue_order_id, original);
    harness
        .exec_engine()
        .borrow_mut()
        .reconcile_fill_report(fill);

    // Overlapping REST and WS use the same trade ID. A second stream replay is suppressed.
    a["status"] = json!("partially_filled");
    a["filled_qty"] = json!("1");
    for _ in 0..2 {
        update(&mut socket, "partial_fill", &a).await;
    }
    let Some(ExecutionEvent::Report(ExecutionReport::Fill(replay))) = events.recv().await else {
        panic!("Expected the overlapping fill report");
    };
    assert_eq!(replay.trade_id, fill.trade_id);
    harness
        .exec_engine()
        .borrow_mut()
        .reconcile_fill_report(&replay);
    {
        let cache = harness.cache().borrow();
        let logical = cache.order(&id).unwrap();
        assert_eq!(logical.trade_ids(), vec![&fill.trade_id]);
        assert_eq!(logical.filled_qty(), Quantity::from(1));
        assert_eq!(logical.venue_order_id(), Some("B".into()));
    }
    let target = if stream_first {
        modify("498");
        assert_eq!(patched.recv().await.unwrap()["replaces"], "B");
        assert!(
            matches!(events.recv().await, Some(ExecutionEvent::Order(OrderEventAny::Updated(ev)))
            if ev.venue_order_id == Some("C".into()) && ev.ts_event == TS.parse::<UnixNanos>().unwrap())
        );
        "C"
    } else {
        "B"
    };
    client
        .cancel_order(CancelOrder::new(
            trader,
            Some(client_id),
            strategy,
            instrument,
            id,
            Some(original),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    assert_eq!(deleted.recv().await.unwrap(), target);
    let mut canceled = order(target, false);
    canceled["status"] = json!("canceled");
    update(&mut socket, "canceled", &canceled).await;
    assert!(
        matches!(events.recv().await, Some(ExecutionEvent::Order(OrderEventAny::Canceled(ev)))
        if ev.venue_order_id == Some(target.into()))
    );
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::accepted("simple", Some("accepted"), true)]
#[case::pending_new("simple", Some("pending_new"), true)]
#[case::pending_replace("simple", Some("pending_replace"), true)]
#[case::bracket("bracket", None, true)]
#[case::oco_outside_window("oco", None, false)]
#[tokio::test]
async fn reconnect_cancels_the_latest_replacement(
    #[case] class: &'static str,
    #[case] pending: Option<&str>,
    #[case] in_window: bool,
    #[values(false, true)] cancel_all: bool,
) {
    use nautilus_model::orders::stubs::TestOrderEventStubs;

    let trader = TraderId::from("TEST-001");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let account = AccountId::from("ALPACA-001");
    let client_id = ClientId::from("ALPACA");
    let local = ClientOrderId::from("PROFIT");
    let mut builder = OrderTestBuilder::new(OrderType::Limit);
    builder
        .trader_id(trader)
        .instrument_id(instrument)
        .client_order_id(local)
        .side(OrderSide::Sell)
        .price(Price::from("120"))
        .quantity(Quantity::from(1));

    if class == "bracket" {
        builder
            .order_list_id("GROUP".into())
            .parent_order_id("ROOT".into());
    } else if class == "oco" {
        builder
            .order_list_id("GROUP".into())
            .contingency_type(ContingencyType::Oco)
            .linked_order_ids(vec!["STOP".into()]);
    }

    let mut tracked = builder.build();
    let strategy = tracked.strategy_id();
    tracked
        .apply(TestOrderEventStubs::submitted(&tracked, account))
        .unwrap();
    tracked
        .apply(TestOrderEventStubs::accepted(&tracked, account, "A".into()))
        .unwrap();
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_order(tracked, None, Some(client_id), false)
        .unwrap();

    let row = |id: &str, price: &str, previous: Option<&str>, next: Option<&str>| {
        let mut row = bracket_row(id, &format!("alias-{id}"), "limit", "sell", false);
        row["order_class"] = json!(class);
        row["limit_price"] = json!(price);
        row["replaces"] = json!(previous);
        row["replaced_by"] = json!(next);
        row["status"] = json!(if next.is_some() { "replaced" } else { "new" });
        row
    };

    let history = match pending {
        Some(_) => vec![
            row("A", "120", None, Some("C")),
            row("C", "122", Some("A"), None),
        ],
        None => vec![
            row("A", "120", None, Some("B")),
            row("B", "121", Some("A"), Some("C")),
            row("C", "122", Some("B"), None),
        ],
    };

    let exact = history.clone();
    let (requests, mut reads) = mpsc::unbounded_channel();
    let (deletes, mut deleted) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route("/v2/account/activities", get(|| async { Json(json!([])) }))
        .route(
            "/v2/account/activities/FILL",
            get(|| async { Json(json!([])) }),
        )
        .route(
            "/v2/orders",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if q["status"] == "open" {
                    return Json(json!([]));
                }
                let (reply, receive) = oneshot::channel();
                requests.send(reply).unwrap();
                Json(receive.await.unwrap())
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                Json(exact.iter().find(|row| row["id"] == id).unwrap().clone())
            })
            .delete(async move |Path(id): Path<String>| {
                deletes.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        );
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, original, mut events, server) =
        connect_with_listener(app, cache, CancellationToken::new(), &ws).await;
    drop(original);

    let expect_update = async |events: &mut mpsc::UnboundedReceiver<ExecutionEvent>,
                               venue: &str| {
        let Some(ExecutionEvent::Order(OrderEventAny::Updated(update))) = events.recv().await
        else {
            panic!("Expected a replacement update for {venue}");
        };
        assert_eq!(update.client_order_id, local);
        assert_eq!(update.venue_order_id, Some(venue.into()));
    };

    let recover = async {
        let mut socket = accept_private(&ws).await;
        let mut reply = reads.recv().await.unwrap();
        let current = history.last().unwrap();

        if let Some(status) = pending {
            let mut transition = history.clone();
            transition[0]["status"] = json!("pending_replace");
            transition[1]["status"] = json!(status);
            reply.send(json!(transition)).unwrap();
            reply = reads.recv().await.unwrap();
            assert!(!client.is_connected());
            assert!(events.try_recv().is_err());

            // Confirm on the same socket before releasing the second REST snapshot
            update(&mut socket, "new", current).await;
            expect_update(&mut events, "C").await;
        }

        let rows = if in_window {
            json!(history)
        } else {
            json!([current])
        };
        reply.send(rows).unwrap();

        if pending.is_none() {
            expect_update(&mut events, "B").await;
            expect_update(&mut events, "C").await;
        }

        let Some(ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, _))) =
            events.recv().await
        else {
            panic!("Expected the current order after replacement");
        };
        assert_eq!(report.client_order_id, Some(local));
        assert_eq!(report.venue_order_id, VenueOrderId::from("C"));
        assert_eq!(report.price, Some(Price::from("122")));

        if cancel_all {
            client
                .cancel_all_orders(CancelAllOrders::new(
                    trader,
                    Some(client_id),
                    strategy,
                    instrument,
                    None,
                    UUID4::new(),
                    0.into(),
                    None,
                    None,
                ))
                .unwrap();
        } else {
            client
                .cancel_order(CancelOrder::new(
                    trader,
                    Some(client_id),
                    strategy,
                    instrument,
                    local,
                    Some("A".into()),
                    UUID4::new(),
                    0.into(),
                    None,
                    None,
                ))
                .unwrap();
        }
        assert_eq!(deleted.recv().await.unwrap(), "C");
    };

    tokio::time::timeout(Duration::from_secs(8), recover)
        .await
        .expect("Replacement recovery did not finish on the same socket");

    client.disconnect().await.unwrap();
    server.abort();
}

#[derive(Debug)]
struct RecoverCancelFill {
    core: StrategyCore,
    fills: mpsc::UnboundedSender<OrderFilled>,
}

nautilus_strategy!(RecoverCancelFill, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        Some(vec![InstrumentId::from("SPY.ALPACA")])
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.fills.send(event.clone()).unwrap();
    }
});

impl DataActor for RecoverCancelFill {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.cancel_order(ClientOrderId::from("TARGET"), None, None)
    }
}

#[tokio::test]
async fn cancel_404_recovers_rest_fills_without_touching_the_resting_order() {
    use std::sync::atomic::AtomicUsize;

    let mut target = order("TARGET", false);
    target["qty"] = json!("2");
    let mut resting = order("RESTING", false);
    resting["type"] = json!("limit");
    resting["time_in_force"] = json!("gtc");
    resting["limit_price"] = json!("450");
    let mut filled = target.clone();
    filled["status"] = json!("filled");
    filled["filled_qty"] = json!("2");
    filled["filled_avg_price"] = json!("500");
    let replay = filled.clone();
    let first = json!({
        "id":"fill-1", "order_id":"TARGET", "symbol":"SPY", "qty":"1",
        "side":"buy", "cum_qty":"1", "price":"500", "transaction_time": TS,
    });
    let second = json!({
        "id":"fill-2", "order_id":"TARGET", "symbol":"SPY", "qty":"1",
        "side":"buy", "cum_qty":"2", "price":"500", "transaction_time": TS,
    });
    let deletes = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let cancel = deletes.clone();
    let fill_queries = requests.clone();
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
                Json(json!({"symbol":"SPY","class":"us_equity","exchange":"ARCA",
                "status":"active","tradable":true,"fractionable":false}))
            }),
        )
        .route(
            "/v2/orders",
            get(move || async move { Json(json!([target, resting])) }),
        )
        .route(
            "/v2/orders/TARGET",
            get(move || async move { Json(filled) }).delete(move || async move {
                cancel.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({"message":"Order not found"})),
                )
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(
                move |Query(query): Query<HashMap<String, String>>| async move {
                    match query.get("order_id") {
                        None => Json(vec![]),
                        Some(id) => {
                            assert_eq!(id, "TARGET");
                            let page = if fill_queries.fetch_add(1, Ordering::SeqCst) == 0 {
                                vec![first.clone(), first]
                            } else {
                                vec![first, second]
                            };
                            Json(page)
                        }
                    }
                },
            ),
        );
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..LiveNodeConfig::default()
    })
    .unwrap()
    .with_exec_engine_config(LiveExecutionEngineConfig {
        reconciliation_startup_delay_secs: 0.0,
        inflight_check_interval_ms: 50,
        inflight_check_threshold_ms: 150,
        open_check_interval_secs: None,
        ..LiveExecutionEngineConfig::default()
    })
    .add_exec_client(
        Some("ALPACA".into()),
        Box::new(nautilus_alpaca::factories::AlpacaExecutionClientFactory),
        Box::new(config),
    )
    .unwrap()
    .build()
    .unwrap();
    let (fills, mut received) = mpsc::unbounded_channel();
    node.add_strategy(RecoverCancelFill {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from("RECOVER-001")),
            ..StrategyConfig::default()
        }),
        fills,
    })
    .unwrap();
    let handle = node.handle();
    let fixture = async {
        let mut socket = accept_private(&ws).await;
        for _ in 0..2 {
            let fill = received.recv().await.unwrap();
            assert_eq!(fill.client_order_id, ClientOrderId::from("TARGET"));
            assert_eq!(fill.venue_order_id, VenueOrderId::from("TARGET"));
            assert_eq!(fill.last_qty, Quantity::from(1));
        }
        update(&mut socket, "fill", &replay).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(200), received.recv())
                .await
                .is_err(),
            "WebSocket replay produced another strategy fill"
        );
        handle.stop();
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(node.run(), fixture)
    })
    .await
    .unwrap();
    result.unwrap();
    let cache = node.kernel().cache();
    let cache = cache.borrow();
    let target = cache.order(&ClientOrderId::from("TARGET")).unwrap();
    assert_eq!(target.status(), OrderStatus::Filled);
    assert_eq!(target.trade_ids().len(), 2);
    let resting = cache.order(&ClientOrderId::from("RESTING")).unwrap();
    assert_eq!(resting.status(), OrderStatus::Accepted);
    assert_eq!(
        resting.venue_order_id(),
        Some(VenueOrderId::from("RESTING"))
    );
    assert_eq!(resting.leaves_qty(), Quantity::from(1));
    let positions = cache.positions_open(None, Some(&target.instrument_id()), None, None, None);
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity, Quantity::from(2));
    assert_eq!(deletes.load(Ordering::SeqCst), 1);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    server.abort();
}
