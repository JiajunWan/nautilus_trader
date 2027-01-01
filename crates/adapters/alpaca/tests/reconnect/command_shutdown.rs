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

//! Execution command outcomes across client shutdown and restart.

use axum::http::Method;
use nautilus_common::{
    live::get_runtime,
    messages::execution::{CancelOrder, ModifyOrder},
};

use super::*;

fn local(id: &str) -> OrderAny {
    OrderTestBuilder::new(OrderType::Limit)
        .trader_id("TEST-001".into())
        .instrument_id("SPY.ALPACA".into())
        .client_order_id(id.into())
        .time_in_force(TimeInForce::Day)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("100"))
        .build()
}

fn working(cache: &RefCell<Cache>, id: &str) -> OrderAny {
    let order = startup::accept_order(local(id), "ALPACA-001".into(), id);
    cache
        .borrow_mut()
        .add_order(order.clone(), None, Some("ALPACA".into()), false)
        .unwrap();
    order
}

fn modify(order: &OrderAny) -> ModifyOrder {
    ModifyOrder::new(
        order.trader_id(),
        Some("ALPACA".into()),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id(),
        None,
        Some(Price::from("99")),
        None,
        UUID4::new(),
        0.into(),
        None,
        None,
    )
}

fn cancel(order: &OrderAny) -> CancelOrder {
    CancelOrder::new(
        order.trader_id(),
        Some("ALPACA".into()),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id(),
        UUID4::new(),
        0.into(),
        None,
        None,
    )
}

type Write = (Method, String, Value, oneshot::Sender<StatusCode>);

async fn next_write(writes: &mut mpsc::UnboundedReceiver<Write>) -> Write {
    tokio::time::timeout(Duration::from_secs(3), writes.recv())
        .await
        .expect("Expected a trading request")
        .unwrap()
}

fn successor(body: &Value) -> Value {
    let mut row = order("NEXT", false);
    row["type"] = json!("limit");
    row["limit_price"] = json!("99");
    row["client_order_id"] = body["client_order_id"].clone();
    row["replaces"] = json!("ORIGINAL");
    row
}

fn broker() -> (Router, mpsc::UnboundedReceiver<Write>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .fallback(
            async move |method: Method, uri: axum::http::Uri, body: axum::body::Bytes| {
                if method == Method::GET {
                    return (StatusCode::OK, Json(json!([])));
                }
                let (reply, result) = oneshot::channel();
                let body = if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&body).unwrap()
                };
                tx.send((method, uri.path().to_owned(), body.clone(), reply))
                    .unwrap();
                let status = result.await.unwrap_or(StatusCode::GATEWAY_TIMEOUT);
                let response = if status == StatusCode::OK {
                    successor(&body)
                } else {
                    json!({"message":"request refused"})
                };
                (status, Json(response))
            },
        );
    (app, rx)
}

fn outcomes(events: &mut mpsc::UnboundedReceiver<ExecutionEvent>) -> Vec<OrderEventAny> {
    std::iter::from_fn(|| events.try_recv().ok())
        .filter_map(|event| match event {
            ExecutionEvent::Order(order) => Some(order),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn shutdown_before_first_poll_settles_each_command_once() {
    // Isolate the single-worker runtime from other tests sharing this binary.
    const WORKERS: &str = "NAUTILUS_WORKER_THREADS";
    if std::env::var(WORKERS).as_deref() != Ok("1") {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "command_shutdown::shutdown_before_first_poll_settles_each_command_once",
            ])
            .env(WORKERS, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }
    assert_eq!(get_runtime().metrics().num_workers(), 1);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let original = working(&cache, "ORIGINAL");
    let other = working(&cache, "OTHER");
    let (app, mut writes) = broker();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, _socket, mut events, server) =
        connect_with_listener(app, cache.clone(), CancellationToken::new(), &ws).await;

    // Hold the only command worker until all commands are registered and the group closes.
    let (started, ready) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let worker = get_runtime().spawn(async move {
        started.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
    });
    ready.await.unwrap();
    let update = modify(&original);
    let waiting = cancel(&original);
    let direct = cancel(&other);
    let modify_id = update.command_id;
    let waiting_id = waiting.command_id;
    let direct_id = direct.command_id;
    client.modify_order(update).unwrap();
    client.cancel_order(waiting).unwrap();
    client.cancel_order(direct).unwrap();
    let group = bracket_orders(original.trader_id(), original.instrument_id(), 1);
    let members = group.each_ref().map(|o| o.client_order_id());
    submit_bracket(&client, &cache, group);
    client.stop().unwrap();
    client.stop().unwrap();
    release.send(()).unwrap();
    worker.await.unwrap();
    client.disconnect().await.unwrap();
    assert!(writes.try_recv().is_err());

    let mut submitted = Vec::new();
    let mut rejected = Vec::new();
    let mut denied = Vec::new();
    for event in outcomes(&mut events) {
        match event {
            OrderEventAny::Submitted(e) => submitted.push(e.client_order_id),
            OrderEventAny::Rejected(e) => rejected.push(e.client_order_id),
            OrderEventAny::ModifyDenied(e) => {
                assert_eq!(e.venue_order_id, original.venue_order_id());
                assert_eq!(e.causation_id, Some(modify_id));
                denied.push(e.causation_id.unwrap());
            }
            OrderEventAny::CancelDenied(e) => {
                let expected = if e.client_order_id == original.client_order_id() {
                    waiting_id
                } else {
                    direct_id
                };
                assert_eq!(e.causation_id, Some(expected));
                denied.push(expected);
            }
            other => panic!("Unexpected event {other:?}"),
        }
    }
    assert_eq!(submitted, members);
    assert_eq!(rejected, members);
    let ids = [modify_id, waiting_id, direct_id];
    assert_eq!(denied.len(), ids.len());
    assert!(ids.iter().all(|id| denied.contains(id)));

    // A closed group drops the command during admission, before any worker owns it.
    let denied = cancel(&other);
    let command_id = denied.command_id;
    client.cancel_order(denied).unwrap();
    assert!(
        matches!(outcomes(&mut events).as_slice(), [OrderEventAny::CancelDenied(e)] if e.causation_id == Some(command_id))
    );

    client.start().unwrap();
    let (connected, _new) = tokio::join!(client.connect(), accept_private(&ws));
    connected.unwrap();
    client.modify_order(modify(&original)).unwrap();
    client.cancel_order(cancel(&original)).unwrap();
    for expected in [Method::PATCH, Method::DELETE] {
        let (method, path, _, reply) = next_write(&mut writes).await;
        assert_eq!(method, expected);
        assert_eq!(path, "/v2/orders/ORIGINAL");
        reply.send(StatusCode::UNPROCESSABLE_ENTITY).unwrap();
    }
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::rejected(StatusCode::UNPROCESSABLE_ENTITY)]
#[case::unknown(StatusCode::INTERNAL_SERVER_ERROR)]
#[tokio::test]
async fn shutdown_during_writes_preserves_broker_outcomes(#[case] status: StatusCode) {
    let cache = Rc::new(RefCell::new(Cache::default()));
    let original = working(&cache, "ORIGINAL");
    let other = working(&cache, "OTHER");
    let (app, mut writes) = broker();
    let (mut client, _socket, mut events, server) =
        connect(app, cache.clone(), CancellationToken::new()).await;
    let submit = local("NEW");
    let cmd = SubmitOrder::from_order(
        &submit,
        submit.trader_id(),
        Some(client.client_id()),
        None,
        UUID4::new(),
        0.into(),
    );
    cache
        .borrow_mut()
        .add_order(submit, None, Some(client.client_id()), false)
        .unwrap();
    let update = modify(&original);
    let direct = cancel(&other);
    let waiting = cancel(&original);
    let modify_id = update.command_id;
    let direct_id = direct.command_id;
    let waiting_id = waiting.command_id;
    client.submit_order(cmd).unwrap();
    client.modify_order(update).unwrap();
    client.cancel_order(direct).unwrap();
    client.cancel_order(waiting).unwrap();
    let mut replies = HashMap::new();
    for _ in 0..3 {
        let (method, _, _, reply) = next_write(&mut writes).await;
        assert!(replies.insert(method, reply).is_none());
    }
    client.reset().unwrap();
    for method in [Method::POST, Method::PATCH, Method::DELETE] {
        replies.remove(&method).unwrap().send(status).unwrap();
    }
    client.disconnect().await.unwrap();
    assert!(writes.try_recv().is_err());
    let orders = outcomes(&mut events);
    assert!(matches!(orders[0], OrderEventAny::Submitted(_)));
    assert!(
        matches!(&orders[1], OrderEventAny::CancelDenied(e) if e.causation_id == Some(waiting_id))
    );
    if status == StatusCode::UNPROCESSABLE_ENTITY {
        assert_eq!(orders.len(), 5);
        assert!(orders.iter().any(
            |e| matches!(e, OrderEventAny::Rejected(r) if r.client_order_id.as_str() == "NEW")
        ));
        assert!(orders.iter().any(
            |e| matches!(e, OrderEventAny::ModifyRejected(r) if r.causation_id == Some(modify_id))
        ));
        assert!(orders.iter().any(
            |e| matches!(e, OrderEventAny::CancelRejected(r) if r.causation_id == Some(direct_id))
        ));
    } else {
        assert_eq!(orders.len(), 2);
    }
    server.abort();
}

#[rstest]
#[case::late_confirmation(Some(StatusCode::OK), "/v2/orders/NEXT")]
#[case::late_refusal(Some(StatusCode::UNPROCESSABLE_ENTITY), "/v2/orders/ORIGINAL")]
#[case::unknown_then_confirmed(Some(StatusCode::INTERNAL_SERVER_ERROR), "/v2/orders/NEXT")]
#[case::timeout_then_confirmed(None, "/v2/orders/NEXT")]
#[tokio::test]
async fn restart_drains_patch_before_routing_the_next_cancel(
    #[case] status: Option<StatusCode>,
    #[case] expected: &str,
) {
    let cache = Rc::new(RefCell::new(Cache::default()));
    let original = working(&cache, "ORIGINAL");
    let (app, mut writes) = broker();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, _socket, mut events, server) =
        connect_with_listener(app, cache, CancellationToken::new(), &ws).await;
    let command = modify(&original);
    let id = command.command_id;
    client.modify_order(command).unwrap();
    let (method, _, body, reply) = next_write(&mut writes).await;
    assert_eq!(method, Method::PATCH);
    client.stop().unwrap();
    client.start().unwrap();
    // Reopen directly after synchronous stop, without an intervening disconnect.
    let (connected, mut socket) = tokio::join!(biased;
        client.connect(),
        async {
            if let Some(status) = status {
                reply.send(status).unwrap();
            }
            // Keep the response pending through the HTTP timeout when status is None.
            accept_private(&ws).await
        },
    );
    connected.unwrap();
    let results = outcomes(&mut events);
    client.cancel_order(cancel(&original)).unwrap();
    match status {
        Some(StatusCode::UNPROCESSABLE_ENTITY) => assert!(
            matches!(results.as_slice(), [OrderEventAny::ModifyRejected(e)] if e.causation_id == Some(id))
        ),
        Some(StatusCode::OK) => assert!(
            matches!(results.as_slice(), [OrderEventAny::Updated(e)] if e.causation_id == Some(id))
        ),
        _ => {
            assert!(results.is_empty());
            cancels::update(&mut socket, "new", &successor(&body)).await;
        }
    }
    let (method, path, _, response) = next_write(&mut writes).await;
    assert_eq!(method, Method::DELETE);
    assert_eq!(path, expected);
    response.send(StatusCode::NO_CONTENT).unwrap();
    client.disconnect().await.unwrap();
    let results = outcomes(&mut events);
    if matches!(status, None | Some(StatusCode::INTERNAL_SERVER_ERROR)) {
        assert!(
            matches!(results.as_slice(), [OrderEventAny::Updated(e)] if e.causation_id == Some(id))
        );
    } else {
        assert!(results.is_empty());
    }
    assert!(writes.try_recv().is_err());
    server.abort();
}
