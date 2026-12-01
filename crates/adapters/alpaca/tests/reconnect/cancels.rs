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

use nautilus_common::messages::execution::{BatchCancelOrders, CancelOrder, ModifyOrder};
use nautilus_model::identifiers::VenueOrderId;

use super::*;

#[rstest]
#[case::submit_http("submit-http", Some("ORIGINAL"))]
#[case::submit_ws("submit-ws", Some("ORIGINAL"))]
#[case::submit_batch("submit-batch", Some("ORIGINAL"))]
#[case::submit_filled("submit-filled", None)]
#[case::replace_ws("replace-ws", Some("SUCCESSOR"))]
#[case::replace_refused("replace-refused", Some("ORIGINAL"))]
#[case::replace_rest_then_stream_rejection("replace-rest-first", Some("SUCCESSOR"))]
#[case::replace_stream_then_rest_rejection("replace-stream-first", Some("SUCCESSOR"))]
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

async fn update(socket: &mut WebSocketStream<TcpStream>, event: &str, row: &Value) {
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

async fn connect(
    app: Router,
    cache: Rc<RefCell<Cache>>,
) -> (
    AlpacaExecutionClient,
    WebSocketStream<TcpStream>,
    mpsc::UnboundedReceiver<ExecutionEvent>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .http_timeout_secs(1)
        .build();
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_exec_event_sender(tx);
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let core = ExecutionClientCore::new(
        trader,
        client_id,
        *ALPACA_VENUE,
        OmsType::Netting,
        AccountId::from("ALPACA-001"),
        AccountType::Margin,
        None,
        cache.clone(),
    );
    let mut client = AlpacaExecutionClient::new(core, &config).unwrap();
    let (connected, socket, _) = tokio::join!(
        client.connect(),
        accept_private(&ws),
        super::register_account(&cache, &mut events)
    );
    connected.unwrap();

    (client, socket, events, server)
}

async fn exercise_cancel(scenario: &str, expected_target: Option<&str>) {
    let (posts, mut post) = mpsc::unbounded_channel::<oneshot::Sender<Value>>();
    let (patches, mut patch) = mpsc::unbounded_channel();
    let (deletes, mut deleted) = mpsc::unbounded_channel();
    let app = Router::new()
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
            axum::routing::patch(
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
        );
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (mut client, mut socket, mut events, server) = connect(app, cache.clone()).await;
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let id = ClientOrderId::from("LOCAL");
    let local = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(instrument)
        .client_order_id(id)
        .time_in_force(TimeInForce::Day)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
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
        let modify_id = UUID4::new();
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
                let pending_reply = if scenario == "replace-stream-first" {
                    update(&mut socket, "rejected", &stale).await;
                    Some(reply)
                } else {
                    reply.send(refusal()).unwrap();
                    None
                };
                let event = events.recv().await.unwrap();
                assert!(matches!(
                    event,
                    ExecutionEvent::Order(OrderEventAny::ModifyRejected(rejected))
                        if rejected.causation_id == Some(modify_id)
                            && rejected.venue_order_id == Some(original_id)
                ));
                modify("498.00", UUID4::new());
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
        if scenario == "replace-refused" {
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
    let (mut client, mut socket, mut events, server) = connect(app, cache).await;

    let modify = |price: &str| {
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
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap();
    };
    // The order and its fill have been read before the positions response completes the mass snapshot.
    armed.store(true, Ordering::Relaxed);
    let replace = async {
        let release = positions.recv().await.unwrap();
        let before_replace = get_atomic_clock_realtime().get_time_ns();
        modify("499");
        let b = patched.recv().await.unwrap();
        assert_eq!(b["replaces"], "A");
        if stream_first {
            update(&mut socket, "new", &b).await;
        }
        let Some(ExecutionEvent::Order(OrderEventAny::Updated(ev))) = events.recv().await else {
            panic!("Expected replacement confirmation");
        };
        let expected: UnixNanos = if stream_first { TS } else { UPDATED }.parse().unwrap();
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
