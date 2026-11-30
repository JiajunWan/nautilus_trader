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

async fn exercise_cancel(scenario: &str, expected_target: Option<&str>) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .http_timeout_secs(1)
        .build();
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
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(tx);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let instrument = InstrumentId::from("SPY.ALPACA");
    let id = ClientOrderId::from("LOCAL");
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
    let (connected, mut socket) = tokio::join!(client.connect(), accept_private(&ws));
    connected.unwrap();
    assert!(matches!(
        events.recv().await,
        Some(ExecutionEvent::Account(_))
    ));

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
        client
            .modify_order(ModifyOrder::new(
                trader,
                Some(client_id),
                strategy,
                instrument,
                id,
                Some(original_id),
                None,
                Some(Price::from("499.00")),
                None,
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap();
        let (alias, reply) = patch.recv().await.unwrap();
        request_cancel(Some(original_id), command_id);
        assert!(
            tokio::time::timeout(Duration::from_millis(60), deleted.recv())
                .await
                .is_err()
        );

        let mut successor = original.clone();
        successor["id"] = json!("SUCCESSOR");
        successor["client_order_id"] = json!(alias);
        successor["replaces"] = json!("ORIGINAL");
        successor["limit_price"] = json!("499.00");
        if scenario == "replace-refused" {
            reply
                .send((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({"message":"replace refused"})),
                ))
                .unwrap();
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
