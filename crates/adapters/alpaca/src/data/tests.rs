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

use std::{borrow::Cow, collections::HashMap};

use axum::{
    Json, Router,
    extract::Path,
    http::{StatusCode, Uri},
    routing::get,
};
use futures_util::SinkExt;
use nautilus_common::{live::runner::set_data_event_sender, messages::data::SubscriptionError};
use nautilus_core::{UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_live::{SocketReconnectRegistry, SocketReconnectRequestOutcome};
use nautilus_model::{
    data::Data,
    enums::MarketStatusAction,
    identifiers::new_generic_spread_id,
    instruments::{Instrument, InstrumentAny},
};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use super::*;
use crate::{common::enums::AlpacaOvernightFeed, http::tests::spend_trading_quota};

const WAIT: Duration = Duration::from_secs(5);
type Reply = oneshot::Sender<(StatusCode, Json<Value>)>;

async fn next_instrument(events: &mut mpsc::UnboundedReceiver<DataEvent>) -> InstrumentAny {
    let Some(DataEvent::Data(Data::Instrument(row))) = timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected instrument publication");
    };
    *row
}

async fn next_response(
    events: &mut mpsc::UnboundedReceiver<DataEvent>,
    request_id: UUID4,
) -> InstrumentResponse {
    let Some(DataEvent::Response(DataResponse::Instrument(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected instrument response");
    };
    assert_eq!(response.correlation_id, request_id);
    *response
}

fn asset(symbol: &str, exchange: &str) -> Value {
    json!({"symbol":symbol, "tradable":true, "exchange":exchange, "class":"us_equity", "status":"active", "fractionable":true})
}

async fn fixture() -> (
    AlpacaDataClientConfig,
    mpsc::UnboundedReceiver<(Uri, Reply)>,
    mpsc::UnboundedReceiver<DataEvent>,
) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = AlpacaDataClientConfig::builder()
        .api_key("test".into())
        .api_secret("test".into())
        .base_url_http_trading(format!("http://{}", http.local_addr().unwrap()))
        .build();
    let (tx, requests) = mpsc::unbounded_channel();
    let app = Router::new().fallback(get(move |uri: Uri| {
        let tx = tx.clone();
        async move {
            let (reply, response) = oneshot::channel();
            tx.send((uri, reply)).unwrap();
            response
                .await
                .unwrap_or((StatusCode::SERVICE_UNAVAILABLE, Json(Value::Null)))
        }
    }));
    tokio::spawn(axum::serve(http, app).into_future());
    let (tx, events) = mpsc::unbounded_channel();
    set_data_event_sender(tx);
    (cfg, requests, events)
}

#[tokio::test]
async fn requests_order_publication_and_drop_stale_or_bounded_changes() {
    let (cfg, mut requests, mut events) = fixture().await;
    let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let id = InstrumentId::from("SPY.ALPACA");
    let request = |bounded: bool| {
        RequestInstrument::new(
            id,
            bounded.then_some(Timestamp::UNIX_EPOCH),
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        )
    };
    let live = request(false);
    client.request_instrument(live.clone()).unwrap();
    let (_, old) = requests.recv().await.unwrap();
    let newer = request(false);
    client.request_instrument(newer.clone()).unwrap();
    let (_, reply) = requests.recv().await.unwrap();
    reply
        .send((StatusCode::OK, Json(asset("SPY", "NYSE"))))
        .unwrap();
    let first = next_instrument(&mut events).await;
    assert_eq!(
        next_response(&mut events, newer.request_id)
            .await
            .data
            .ts_init(),
        first.ts_init()
    );

    old.send((StatusCode::OK, Json(asset("SPY", "OLD"))))
        .unwrap();
    let stale = next_response(&mut events, live.request_id).await;
    assert!(stale.data.same_definition(&first));
    assert_eq!(stale.data.ts_init(), first.ts_init());

    let bounded = request(true);
    client.request_instrument(bounded.clone()).unwrap();
    requests
        .recv()
        .await
        .unwrap()
        .1
        .send((StatusCode::OK, Json(asset("SPY", "BOUNDED"))))
        .unwrap();
    let historical = next_response(&mut events, bounded.request_id).await;
    assert!(historical.start.is_some());
    assert!(!historical.data.same_definition(&first));
    client
        .subscribe_instrument(SubscribeInstrument::new(
            id,
            None,
            Some(*ALPACA),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    assert!(next_instrument(&mut events).await.same_definition(&first));
    client.request_instrument(request(false)).unwrap();
    requests
        .recv()
        .await
        .unwrap()
        .1
        .send((StatusCode::NOT_FOUND, Json(Value::Null)))
        .unwrap();
    assert!(matches!(
        events.recv().await,
        Some(DataEvent::RequestFailed(_))
    ));
}

#[rstest]
#[case::stop("stop")]
#[case::reset("reset")]
#[case::disconnect("disconnect")]
#[case::dispose("dispose")]
#[tokio::test]
async fn shutdown_settles_pending_requests_and_discards_late_definitions(#[case] shutdown: &str) {
    let (cfg, mut requests, mut events) = fixture().await;
    let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let request = |id| RequestInstrument::new(id, None, None, None, UUID4::new(), 0.into(), None);
    let spy = InstrumentId::from("SPY.ALPACA");
    let qqq = InstrumentId::from("QQQ.ALPACA");

    let pending = request(qqq);
    client.request_instrument(pending.clone()).unwrap();
    let (_, late) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();

    let completed = request(spy);
    client.request_instrument(completed.clone()).unwrap();
    let (_, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    reply
        .send((StatusCode::OK, Json(asset("SPY", "NYSE"))))
        .unwrap();
    assert_eq!(next_instrument(&mut events).await.id(), spy);
    next_response(&mut events, completed.request_id).await;

    // Release a bounded lookup immediately before shutdown so either side can win.
    let mut racing = request(spy);
    racing.start = Some(Timestamp::UNIX_EPOCH);
    client.request_instrument(racing.clone()).unwrap();
    let (_, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    reply
        .send((StatusCode::OK, Json(asset("SPY", "NYSE"))))
        .unwrap();

    match shutdown {
        "stop" => client.stop(),
        "reset" => client.reset(),
        "disconnect" => client.disconnect().await,
        "dispose" => client.dispose(),
        _ => unreachable!(),
    }
    .unwrap();
    let mut settled = Vec::new();
    for _ in 0..2 {
        match events.try_recv().unwrap() {
            DataEvent::RequestFailed(failure) => {
                assert_eq!(failure.reason, "Alpaca data client stopped");
                assert!(failure.response.is_none());
                settled.push(failure.request_id);
            }
            DataEvent::Response(DataResponse::Instrument(response)) => {
                assert_eq!(response.correlation_id, racing.request_id);
                settled.push(response.correlation_id);
            }
            event => panic!("unexpected event: {event:?}"),
        }
    }
    assert!(settled.contains(&pending.request_id) && settled.contains(&racing.request_id));
    assert!(client.request_instrument(request(spy)).is_err());

    if shutdown == "reset" {
        assert!(
            !client
                .definitions
                .lock()
                .unwrap()
                .deliver_current(spy, &client.sender)
                .unwrap()
        );
    }
    client.disconnect().await.unwrap();
    client.tasks.start_generation().unwrap();
    let _ = late.send((StatusCode::OK, Json(asset("QQQ", "OLD"))));
    let fresh = request(qqq);
    client.request_instrument(fresh.clone()).unwrap();
    let (_, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    reply
        .send((StatusCode::OK, Json(asset("QQQ", "NEW"))))
        .unwrap();
    let current = next_instrument(&mut events).await;
    assert_eq!(current.info().unwrap().get_str("exchange"), Some("NEW"));
    assert!(
        next_response(&mut events, fresh.request_id)
            .await
            .data
            .same_definition(&current)
    );
    client.disconnect().await.unwrap();
    assert!(events.try_recv().is_err());
}

#[rstest]
fn equal_timestamps_use_last_row_and_unchanged_reads_advance_version() {
    use crate::provider::AlpacaAsset;
    let make = |exchange, ts: u64| {
        serde_json::from_value::<AlpacaAsset>(asset("SPY", exchange))
            .unwrap()
            .instrument(ts.into())
            .unwrap()
    };
    let (tx, mut events) = mpsc::unbounded_channel();
    let sender = tx.into();
    let mut book = DefinitionStore::default();
    let mut response = |rows| {
        let mut r = DataResponse::Instruments(InstrumentsResponse::new(
            UUID4::new(),
            "ALPACA".into(),
            *ALPACA,
            rows,
            None,
            None,
            0.into(),
            None,
        ));
        book.apply_response(&mut r, &sender).unwrap();
        let DataResponse::Instruments(r) = r else {
            unreachable!()
        };
        r.data
    };
    assert!(response(vec![make("A", 1), make("B", 1)])[0].same_definition(&make("B", 1)));
    assert!(matches!(
        events.try_recv(),
        Ok(DataEvent::Data(Data::Instrument(_)))
    ));
    assert_eq!(response(vec![make("B", 3)])[0].ts_init().as_u64(), 3);
    let stale = response(vec![make("A", 2)]);
    assert!(stale[0].same_definition(&make("B", 3)));
    assert_eq!(stale[0].ts_init().as_u64(), 3);
    assert!(events.try_recv().is_err());
    response(vec![make("C", 3)]);
    assert!(
        matches!(events.try_recv(), Ok(DataEvent::Data(Data::Instrument(row))) if row.same_definition(&make("C", 3)))
    );
}

async fn pending_stock_auth(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let mut socket = accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap();
    let auth = socket.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&auth.into_data()).unwrap()["action"],
        "auth"
    );
    socket
}

async fn accept_stock_socket(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let mut socket = pending_stock_auth(listener).await;
    socket
        .send(Message::text(r#"[{"T":"success","msg":"authenticated"}]"#))
        .await
        .unwrap();
    socket
}

#[tokio::test]
async fn mixed_trades_without_option_feed_keep_equities_and_first_error() {
    timeout(WAIT, async {
        let (mut cfg, mut requests, _events) = fixture().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
        let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
        let broker = async {
            let (_, reply) = requests.recv().await.unwrap();
            reply.send((StatusCode::OK, Json(json!([])))).unwrap();
            accept_stock_socket(&ws).await
        };
        let (connected, mut socket) = tokio::join!(client.connect(), broker);
        connected.unwrap();

        let spy = InstrumentId::from("SPY.ALPACA");
        let aapl = InstrumentId::from("AAPL.ALPACA");
        let option = InstrumentId::from("SPY270115C00650000.ALPACA");
        let ids = [spy, option, "QQQ.XNAS".into(), aapl];
        let cmd = SubscribeTrades::new(
            ids,
            Some(client.client_id()),
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        );
        let error = client
            .subscribe_trades(cmd)
            .unwrap_err()
            .downcast::<SubscriptionError>()
            .unwrap();
        assert_eq!(error.instrument_ids_accepted, [spy, aapl]);
        assert!(error.source.to_string().contains("option feed"));
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"subscribe","trades":["AAPL","SPY"]})
        );
        client.disconnect().await.unwrap();
    })
    .await
    .expect("Mixed trade subscription timed out");
}

#[tokio::test]
async fn live_bar_batches_keep_valid_members_and_only_release_matching_types() {
    timeout(WAIT, async {
        let (mut cfg, mut requests, mut events) = fixture().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
        let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();

        let broker = async {
            let (_, reply) = requests.recv().await.unwrap();
            reply.send((StatusCode::OK, Json(json!([])))).unwrap();
            accept_stock_socket(&ws).await
        };

        let (connected, mut socket) = tokio::join!(client.connect(), broker);
        connected.unwrap();

        let spy = BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
        let aapl = BarType::from("AAPL.ALPACA-1-MINUTE-LAST-EXTERNAL");
        let unsupported = BarType::from("SPY.ALPACA-5-MINUTE-LAST-EXTERNAL");
        let composite = BarType::from("AAPL.ALPACA-1-MINUTE-LAST-EXTERNAL@30-SECOND-EXTERNAL");
        let option = InstrumentId::from("SPY270115C00650000.ALPACA");
        let spread = new_generic_spread_id(&[
            (option, 1),
            (InstrumentId::from("SPY270115C00660000.ALPACA"), -1),
        ])
        .unwrap();
        let types = [
            spy,
            unsupported,
            live_bar_type(option),
            live_bar_type(spread),
            BarType::from("SPY.ALPACA-1-MINUTE-LAST-INTERNAL"),
            BarType::from("SPY.ALPACA-1-MINUTE-BID-EXTERNAL"),
            BarType::from("QQQ.XNAS-1-MINUTE-LAST-EXTERNAL"),
            composite,
            aapl,
        ];
        let e = client
            .subscribe_bars(SubscribeBars::new(
                types,
                Some(client.client_id()),
                None,
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap_err()
            .downcast::<SubscriptionError>()
            .unwrap();
        assert_eq!(e.bar_types_accepted, [spy, aapl]);
        assert!(e.instrument_ids_accepted.is_empty());
        assert!(e.source.to_string().contains(&unsupported.to_string()));
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"subscribe","bars":["AAPL","SPY"]})
        );

        let e = client
            .unsubscribe_bars(&UnsubscribeBars::new(
                [composite, spy],
                None,
                Some(*ALPACA),
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap_err()
            .downcast::<SubscriptionError>()
            .unwrap();
        assert_eq!(e.bar_types_accepted, [spy]);
        assert!(e.source.to_string().contains(&composite.to_string()));

        // The subscription acknowledgement arrives after the release
        socket
            .send(Message::text(
                r#"[{"T":"subscription","bars":["AAPL","SPY"]}]"#,
            ))
            .await
            .unwrap();
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"unsubscribe","bars":["SPY"]})
        );
        let rows: Vec<Value> =
            serde_json::from_str(include_str!("../../test_data/stock_stream_mixed.json")).unwrap();
        let row = rows.iter().find(|row| row["T"] == "b").unwrap();
        for frame in [json!([{"T":"subscription","bars":["AAPL"]}]), json!([row])] {
            socket.send(Message::text(frame.to_string())).await.unwrap();
        }

        let Some(DataEvent::Data(Data::Bar(bar))) = events.recv().await else {
            panic!("Expected an AAPL bar");
        };

        assert_eq!(bar.bar_type, aapl);
        client.disconnect().await.unwrap();
    })
    .await
    .expect("Alpaca bar subscription timed out");
}

#[tokio::test]
async fn failed_overnight_authentication_releases_both_socket_handles() {
    let (mut cfg, mut requests, _events) = fixture().await;
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
    cfg.overnight_feed = Some(AlpacaOvernightFeed::Overnight);
    let registry = SocketReconnectRegistry::default();
    let id = ClientId::from("ALPACA");
    let mut client = registry.scope(|| AlpacaDataClient::new(id, &cfg).unwrap());
    let endpoints = ["alpaca-sip-data-streams", "alpaca-overnight-data-streams"];
    let broker = async {
        let (_, reply) = requests.recv().await.unwrap();
        reply.send((StatusCode::OK, Json(json!([])))).unwrap();
        let primary = accept_stock_socket(&ws).await;
        let mut overnight = pending_stock_auth(&ws).await;
        let handles = endpoints.map(|label| registry.handle(id, label.into()).unwrap());
        overnight
            .send(Message::text(
                r#"[{"T":"error","code":402,"msg":"auth failed"}]"#,
            ))
            .await
            .unwrap();
        (primary, overnight, handles)
    };
    let (result, (_primary, _overnight, handles)) =
        timeout(WAIT, async { tokio::join!(client.connect(), broker) })
            .await
            .unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("authentication rejected")
    );

    for (label, handle) in endpoints.into_iter().zip(handles) {
        assert!(registry.handle(id, label.into()).is_none());
        assert_eq!(
            handle.request_reconnect(),
            SocketReconnectRequestOutcome::Closed
        );
    }
}

#[tokio::test]
async fn stock_status_resubscribes_between_quotation_and_trading_resumption() {
    timeout(Duration::from_secs(15), async {
        let (mut cfg, mut requests, mut events) = fixture().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
        cfg.update_instruments_interval_mins = 0;
        let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
        let http = tokio::spawn(async move {
            // The existing definition refresh runs once at startup and once at reconnect.
            for _ in 0..2 {
                let (uri, reply) = requests.recv().await.unwrap();
                assert_eq!(uri.path(), "/v2/assets");
                reply
                    .send((StatusCode::OK, Json(json!([asset("AAPL", "NASDAQ")]))))
                    .unwrap();
            }
            requests
        });
        let (connected, mut socket) = tokio::join!(client.connect(), accept_stock_socket(&ws));
        connected.unwrap();
        let id = next_instrument(&mut events).await.id();
        let option = InstrumentId::from("SPY270115C00650000.ALPACA");
        let error = client
            .subscribe_instrument_status(SubscribeInstrumentStatus::new(
                [id, option],
                None,
                Some(*ALPACA),
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap_err()
            .downcast::<SubscriptionError>()
            .unwrap();
        assert_eq!(error.instrument_ids_accepted, [id]);
        assert!(
            client
                .option_subscriptions
                .borrow()
                .symbols()
                .next()
                .is_none()
        );
        let rows: Vec<Value> =
            serde_json::from_str(include_str!("../../test_data/stock_status.json")).unwrap();
        for (i, row) in rows.iter().enumerate() {
            if i == 2 {
                drop(socket);
                let mut interrupted = pending_stock_auth(&ws).await;
                assert!(!client.is_connected());
                let reconnect = client.connect();
                tokio::pin!(reconnect);
                assert!(
                    timeout(Duration::from_millis(50), &mut reconnect)
                        .await
                        .is_err()
                );
                interrupted
                    .send(Message::text(
                        r#"[{"T":"error","code":404,"msg":"auth timeout"}]"#,
                    ))
                    .await
                    .unwrap();
                let (result, replacement) = tokio::join!(&mut reconnect, accept_stock_socket(&ws));
                result.unwrap();
                socket = replacement;
            }
            if i != 1 {
                let msg = socket.next().await.unwrap().unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&msg.into_data()).unwrap(),
                    json!({"action":"subscribe","statuses":["AAPL"]})
                );
                socket
                    .send(Message::text(
                        r#"[{"T":"subscription","statuses":["AAPL"]}]"#,
                    ))
                    .await
                    .unwrap();
            }
            socket
                .send(Message::text(json!([row]).to_string()))
                .await
                .unwrap();
            let Some(DataEvent::Data(Data::InstrumentStatus(status))) = events.recv().await else {
                panic!("Expected Alpaca status");
            };
            assert_eq!(status.instrument_id, id);
            assert_eq!(
                status.ts_event,
                iso8601_to_unix_nanos(row["t"].as_str().unwrap()).unwrap()
            );
            assert!(status.ts_init > status.ts_event);
            let (action, trading, quoting) = [
                (MarketStatusAction::Halt, false, None),
                (MarketStatusAction::Quoting, false, Some(true)),
                (MarketStatusAction::Trading, true, None),
            ][i];
            assert_eq!(
                (status.action, status.is_trading, status.is_quoting),
                (action, Some(trading), quoting)
            );
            if i == 0 {
                assert_eq!(
                    status.reason.unwrap().as_str(),
                    "T12: Trading Halted; For information requested by NASDAQ"
                );
                assert_eq!(status.trading_event.unwrap().as_str(), "H: Trading Halt");
            }
        }

        client
            .unsubscribe_instrument_status(&UnsubscribeInstrumentStatus::new(
                id,
                None,
                Some(*ALPACA),
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
            .unwrap();
        let msg = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&msg.into_data()).unwrap(),
            json!({"action":"unsubscribe","statuses":["AAPL"]})
        );
        socket
            .send(Message::text(r#"[{"T":"subscription","statuses":[]}]"#))
            .await
            .unwrap();
        let mut requests = http.await.unwrap();
        client.disconnect().await.unwrap();
        assert!(requests.try_recv().is_err());
    })
    .await
    .expect("Status subscribe, reconnect or unsubscribe timed out");
}

#[tokio::test]
async fn reconnects_share_one_refresh_worker_and_rescan_all_equities() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
    cfg.update_instruments_interval_mins = 0;
    let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let cycle = async {
        let (uri, reply) = requests.recv().await.unwrap();
        assert_eq!(uri.path(), "/v2/assets");
        reply
            .send((StatusCode::OK, Json(json!([asset("SPY", "A")]))))
            .unwrap();
        accept_stock_socket(&ws).await
    };
    let (connected, mut socket) = timeout(WAIT, async { tokio::join!(client.connect(), cycle) })
        .await
        .unwrap();
    connected.unwrap();
    assert_eq!(next_instrument(&mut events).await.symbol().as_str(), "SPY");
    for pass in 0..2 {
        drop(socket);
        socket = timeout(WAIT, accept_stock_socket(&ws)).await.unwrap();
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        assert_eq!(uri.path(), "/v2/assets");
        let mut rows = vec![asset("SPY", "B"), asset("NEW", "A")];
        let expected = if pass == 0 {
            vec!["SPY", "NEW"]
        } else {
            rows.push(asset("NEXT", "A"));
            vec!["NEXT"]
        };
        reply.send((StatusCode::OK, Json(json!(rows)))).unwrap();
        for name in expected {
            assert_eq!(next_instrument(&mut events).await.symbol().as_str(), name);
        }
        assert_eq!(client.tasks.len(), 2);
    }
    client.disconnect().await.unwrap();
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn option_chain_query_and_subscription_lifetimes_have_distinct_scopes() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.load_symbols = Some(vec!["SPY".into()]);
    let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let refresh = client.refresh();
    let market = [
        client.subscriptions.subscribe(),
        client.option_subscriptions.subscribe(),
    ];
    let spy = InstrumentId::from("SPY.ALPACA");
    let option = InstrumentId::from("SPXW261216C07350000.ALPACA");
    let params = serde_json::from_value(json!({
        "option_underlying": "SPX",
        "expiration_date_gte": "2026-12-16",
        "expiration_date_lte": "2026-12-16"
    }))
    .unwrap();
    let request = RequestInstruments::new(
        None,
        None,
        None,
        Some(*ALPACA),
        UUID4::new(),
        0.into(),
        Some(params),
    );
    let correlation = request.request_id;
    client.request_instruments(request).unwrap();
    let (uri, reply) = requests.recv().await.unwrap();
    assert!(
        uri.query()
            .unwrap()
            .contains("expiration_date_gte=2026-12-16")
    );
    let contract = json!({
        "symbol":option.symbol.as_str(),"underlying_symbol":"SPX","root_symbol":"SPXW",
        "expiration_date":"2026-12-16","type":"call","style":"european","strike_price":"7350",
        "status":"active","tradable":true,"size":"100","multiplier":"100",
        "deliverables":[{"type":"cash","symbol":"USD","allocation_percentage":"100","settlement_method":"CADF","delayed_settlement":false}]
    });
    reply
        .send((StatusCode::OK, Json(json!({"option_contracts":[contract]}))))
        .unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert_eq!(uri.path(), "/v2/calendar");
    reply
        .send((
            StatusCode::OK,
            Json(json!([{"date":"2026-12-16","open":"09:30","close":"16:00"}])),
        ))
        .unwrap();
    assert_eq!(next_instrument(&mut events).await.id(), option);
    let Some(DataEvent::Response(DataResponse::Instruments(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected chain response");
    };
    assert_eq!(response.correlation_id, correlation);
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].id(), option);
    let configured = client.configured.clone();
    let scope = || refresh.scope(&configured, &market);
    assert!(!scope().all_equities);
    assert_eq!(scope().ids, [spy].into());
    client
        .subscribe_instrument(SubscribeInstrument::new(
            option,
            None,
            Some(*ALPACA),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    assert_eq!(next_instrument(&mut events).await.id(), option);
    assert_eq!(scope().ids, [spy, option].into());
    client.option_subscriptions.send_modify(|s| {
        s.change(StockChannel::Quotes, [option.symbol], true);
    });
    client
        .unsubscribe_instrument(&UnsubscribeInstrument::new(
            option,
            None,
            Some(*ALPACA),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    assert_eq!(scope().ids, [spy, option].into());
    client.option_subscriptions.send_modify(|s| {
        s.change(StockChannel::Quotes, [option.symbol], false);
    });
    assert_eq!(scope().ids, [spy].into());
}

#[tokio::test(start_paused = true)]
async fn definition_refresh_completes_as_quota_replenishes() {
    const SYMBOLS: u32 = 48;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = AlpacaDataClientConfig::builder()
        .api_key("refresh-key".into())
        .api_secret("secret".into())
        .base_url_http_trading(format!("http://{}", listener.local_addr().unwrap()))
        .load_symbols((0..SYMBOLS).map(|i| format!("S{i}")).collect())
        .http_timeout_secs(2)
        .build();
    let app = Router::new().route(
        "/v2/assets/{symbol}",
        get(async |Path(symbol): Path<String>| Json(asset(&symbol, "NYSE"))),
    );

    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let (tx, mut events) = mpsc::unbounded_channel();
    set_data_event_sender(tx);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();

    // At one call per 60 ms, the full refresh exceeds the per-request timeout
    spend_trading_quota(&client.trading, 1_000, 1_000).await;
    let start = tokio::time::Instant::now();
    let mut pending = client.configured.ids.clone();
    let refresh = client.refresh();
    refresh
        .fetch(client.configured.clone(), false)
        .await
        .unwrap();
    assert!(start.elapsed() >= Duration::from_millis(60) * SYMBOLS);

    while let Ok(DataEvent::Data(Data::Instrument(row))) = events.try_recv() {
        assert!(pending.remove(&row.id()));
    }
    assert!(pending.is_empty());
    server.abort();
}

#[tokio::test]
async fn failed_lookup_preserves_its_definition_and_other_ids_can_advance() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.load_symbols = Some(vec!["SPY".into(), "QQQ".into()]);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let refresh = client.refresh();
    for success in [true, false] {
        let serve = async {
            for _ in 0..2 {
                let (uri, reply) = requests.recv().await.unwrap();
                let symbol = uri.path().rsplit('/').next().unwrap();
                let (status, body) = match (symbol, success) {
                    ("SPY", false) => (StatusCode::NOT_FOUND, Value::Null),
                    (_, true) => (StatusCode::OK, asset(symbol, "FIRST")),
                    (_, false) => (StatusCode::OK, asset(symbol, "UPDATED")),
                };
                reply.send((status, Json(body))).unwrap();
            }
        };
        let (result, ()) = tokio::join!(refresh.fetch(client.configured.clone(), false), serve);
        assert_eq!(result.is_ok(), success);
        if success {
            assert!(events.try_recv().is_ok());
            assert!(events.try_recv().is_ok());
        }
    }
    assert!(
        matches!(events.try_recv(), Ok(DataEvent::Data(Data::Instrument(row))) if row.symbol().as_str() == "QQQ")
    );
    assert!(events.try_recv().is_err());
    let spy = InstrumentId::from("SPY.ALPACA");
    assert!(
        client
            .definitions
            .lock()
            .unwrap()
            .deliver_current(spy, &client.sender)
            .unwrap()
    );
    assert!(
        matches!(events.try_recv(), Ok(DataEvent::Data(Data::Instrument(row))) if row.id() == spy && row.info().unwrap().get_str("exchange") == Some("FIRST"))
    );
}

#[tokio::test]
async fn reset_cancels_an_in_flight_periodic_refresh() {
    let (mut config, mut requests, mut events) = fixture().await;
    assert_eq!(config.update_instruments_interval_mins, 60);
    config.load_symbols = Some(vec!["SPY".into()]);
    let mut client = AlpacaDataClient::new("ALPACA".into(), &config).unwrap();
    let market = [
        client.subscriptions.subscribe(),
        client.option_subscriptions.subscribe(),
    ];
    client
        .tasks
        .spawn(client.refresh().run(
            client.configured.clone(),
            market,
            Arc::default(),
            Duration::from_millis(5),
        ))
        .unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert_eq!(uri.path(), "/v2/assets/SPY");
    reply
        .send((StatusCode::OK, Json(asset("SPY", "FIRST"))))
        .unwrap();
    assert_eq!(next_instrument(&mut events).await.symbol().as_str(), "SPY");
    let (_, late) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    client.reset().unwrap();
    let _ = late.send((StatusCode::OK, Json(asset("SPY", "STALE"))));
    client.disconnect().await.unwrap();
    assert!(events.try_recv().is_err());
    assert!(requests.try_recv().is_err());
}

fn history_query(uri: &Uri) -> HashMap<Cow<'_, str>, Cow<'_, str>> {
    url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect()
}

fn stock_history_rows() -> Value {
    serde_json::from_str(include_str!("../../test_data/stock_history.json")).unwrap()
}

// Wait for every concurrent request before replying to any of them
async fn pending_history_requests(
    requests: &mut mpsc::UnboundedReceiver<(Uri, Reply)>,
    count: usize,
) -> Vec<(Uri, Reply)> {
    let mut pending = Vec::with_capacity(count);
    for _ in 0..count {
        pending.push(timeout(WAIT, requests.recv()).await.unwrap().unwrap());
    }
    pending
}

async fn dual_feed_fixture() -> (
    AlpacaDataClient,
    mpsc::UnboundedReceiver<(Uri, Reply)>,
    mpsc::UnboundedReceiver<DataEvent>,
) {
    let (mut cfg, requests, events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    cfg.overnight_feed = Some(AlpacaOvernightFeed::Boats);
    (
        AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap(),
        requests,
        events,
    )
}

async fn history_failure(
    events: &mut mpsc::UnboundedReceiver<DataEvent>,
    request_id: UUID4,
) -> DataRequestFailed {
    let Some(DataEvent::RequestFailed(failure)) = timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("Expected a failed history request");
    };
    assert_eq!(failure.request_id, request_id);
    assert!(events.try_recv().is_err());
    failure
}

#[rstest]
#[case::valid_quote(5, true, Some(1))]
#[case::withdrawal_only(0, true, None)]
#[case::empty_success(0, false, Some(0))]
#[tokio::test]
async fn historical_quotes_distinguish_partial_failure_from_empty_success(
    #[case] bid_size: u32,
    #[case] fail: bool,
    #[case] expected_rows: Option<usize>,
) {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let spy = InstrumentId::from("SPY.ALPACA");
    let request_id = UUID4::new();
    let request = RequestQuotes::new(spy, None, None, None, None, request_id, 0.into(), None);
    client.request_quotes(request).unwrap();

    let (_, first) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let quote = json!({"bp":3,"bs":bid_size,"ap":3,"as":5,"t":"2026-11-25T15:00:00Z"});
    let page = json!({"quotes":[quote],"next_page_token":fail.then_some("next")});
    first.send((StatusCode::OK, Json(page))).unwrap();

    let response = if fail {
        let (_, second) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        second
            .send((StatusCode::OK, Json(json!({"quotes":[{}]}))))
            .unwrap();
        let failure = history_failure(&mut events, request_id).await;
        assert!(failure.reason.contains("Invalid Alpaca response"));
        failure.response
    } else {
        let Some(DataEvent::Response(response)) = timeout(WAIT, events.recv()).await.unwrap()
        else {
            panic!("Expected a successful empty response");
        };
        Some(response)
    };

    match (response, expected_rows) {
        (Some(DataResponse::Quotes(response)), Some(count)) => {
            assert_eq!(response.correlation_id, request_id);
            assert_eq!(response.instrument_ids, [spy]);
            assert_eq!(response.data.len(), count);
        }
        (None, None) => {}
        _ => panic!("Unexpected quotes payload"),
    }
}

#[tokio::test]
async fn historical_quotes_skip_withdrawals_before_the_global_limit() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let spy = InstrumentId::from("SPY.ALPACA");
    let request_id = UUID4::new();
    client
        .request_quotes(RequestQuotes::new(
            vec![InstrumentId::from("AAPL.ALPACA"), spy],
            None,
            None,
            NonZeroUsize::new(1),
            None,
            request_id,
            0.into(),
            None,
        ))
        .unwrap();
    for _ in 0..3 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = uri.query().unwrap();
        let (quote, token) = match uri.path() {
            "/v2/stocks/AAPL/quotes" if query.contains("page_token=older") => {
                assert!(!query.contains("limit=10000"));
                (
                    json!({"bp":3,"bs":1,"ap":3.10,"as":5,"t":"2026-11-25T14:59:59Z"}),
                    "unused",
                )
            }
            "/v2/stocks/AAPL/quotes" => (
                json!({"bp":0,"bs":0,"ap":3.10,"as":5,"t":"2026-11-25T15:00:00Z"}),
                "older",
            ),
            "/v2/stocks/SPY/quotes" => (
                json!({"bp":2.4,"bs":5,"ap":2.4,"as":5,"t":"2026-11-25T15:00:01Z"}),
                "unused",
            ),
            path => panic!("unexpected path {path}"),
        };
        let body = json!({"quotes":[quote], "next_page_token":token});
        reply.send((StatusCode::OK, Json(body))).unwrap();
    }
    let Some(DataEvent::Response(DataResponse::Quotes(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected a quotes response");
    };
    assert_eq!(response.correlation_id, request_id);
    let [quote] = response.data.as_ref() else {
        panic!("expected only the locked quote");
    };
    assert_eq!(quote.instrument_id, spy);
    assert_eq!(quote.bid_price, quote.ask_price);
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::stock("SPY")]
#[case::option("SPY261127C00690000")]
#[tokio::test]
async fn historical_bar_windows_match_a_single_request(#[case] symbol: &str) {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let bar_type = nautilus_model::data::BarType::from(
        format!("{symbol}.ALPACA-1-MINUTE-LAST-EXTERNAL").as_str(),
    );
    let open: Timestamp = "2026-11-25T09:30:00-05:00".parse().unwrap();
    let first = open + jiff::SignedDuration::from_mins(1);
    let last = open + jiff::SignedDuration::from_mins(2);
    let mut fetch = async |start: Timestamp, end: Timestamp| {
        client
            .request_bars(RequestBars::new(
                bar_type,
                Some(start),
                Some(end),
                None,
                None,
                UUID4::new(),
                0.into(),
                None,
            ))
            .unwrap();
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        let from = query["start"].parse::<Timestamp>().unwrap();
        let to = query["end"].parse::<Timestamp>().unwrap();
        let rows: Vec<_> = [open, first, last]
            .into_iter()
            .filter(|time| (from..=to).contains(time))
            .map(|time| json!({"t":time.to_string(),"o":1,"h":1,"l":1,"c":1,"v":1}))
            .collect();
        let body = match uri.path() {
            "/v2/stocks/SPY/bars" => json!({"bars": rows}),
            "/v1beta1/options/bars" => json!({"bars": {(symbol): rows}}),
            path => panic!("unexpected path {path}"),
        };
        reply.send((StatusCode::OK, Json(body))).unwrap();
        let Some(DataEvent::Response(mut response)) = timeout(WAIT, events.recv()).await.unwrap()
        else {
            panic!("expected historical bars");
        };
        let count = response.record_count();
        response.trim_to_bounds();
        assert_eq!(response.record_count(), count);
        let DataResponse::Bars(response) = response else {
            panic!("expected historical bars");
        };
        assert_eq!(response.start, Some(start.into()));
        assert_eq!(response.end, Some(end.into()));
        response.data.to_vec()
    };

    let whole = fetch(first, last).await;
    let mut parts = fetch(first, first).await;
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].ts_event, UnixNanos::from(open));
    assert_eq!(parts[0].ts_init, UnixNanos::from(first));
    parts.extend(fetch(first + jiff::SignedDuration::from_nanos(1), last).await);
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[1].ts_init, UnixNanos::from(last));
    assert_eq!(parts, whole);
}

#[rstest]
#[case::stock("SPY.ALPACA-1-HOUR-LAST-EXTERNAL")]
#[case::option("SPY261127C00690000.ALPACA-1-HOUR-LAST-EXTERNAL")]
#[case::index("SPX.ALPACA-1-HOUR-INDEX-EXTERNAL")]
#[tokio::test]
async fn historical_bars_exclude_the_open_period(
    #[case] bar_type: BarType,
    #[values(false, true)] future_end: bool,
) {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    cfg.index_symbols = vec!["SPX".into()];
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let hour = jiff::SignedDuration::from_hours(1);
    let current_open = Timestamp::now() - jiff::SignedDuration::from_mins(30);
    let end = future_end.then_some(current_open + hour);

    // A future end can fall on the next New York day
    let request = RequestBars::new(
        bar_type,
        future_end.then_some(current_open),
        end,
        None,
        None,
        UUID4::new(),
        0.into(),
        None,
    );
    client.request_bars(request).unwrap();

    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let bar = |time: Timestamp| json!({"t":time.to_string(),"o":1,"h":1,"l":1,"c":1,"v":1});
    let rows = [bar(current_open - hour), bar(current_open)];
    let body = match uri.path() {
        "/v2/stocks/SPY/bars" => json!({"bars": rows}),
        "/v1beta1/options/bars" | "/v1beta1/indices/bars" => {
            json!({"bars": {(bar_type.instrument_id().symbol.as_str()): rows}})
        }
        path => panic!("unexpected path {path}"),
    };
    reply.send((StatusCode::OK, Json(body))).unwrap();
    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical bars");
    };
    assert_eq!(response.end, end.map(UnixNanos::from));
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].ts_init, UnixNanos::from(current_open));
}

#[rstest]
#[case::stock("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL")]
#[case::option("SPY261127C00690000.ALPACA-1-MINUTE-LAST-EXTERNAL")]
#[case::index("SPX.ALPACA-1-MINUTE-INDEX-EXTERNAL")]
#[tokio::test]
async fn latest_bars_page_back_past_an_open_bar(#[case] bar_type: BarType) {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    cfg.index_symbols = vec!["SPX".into()];
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let end: Timestamp = "2026-11-25T14:32:00Z".parse().unwrap();
    let symbol = bar_type.instrument_id().symbol.to_string();
    client
        .request_bars(RequestBars::new(
            bar_type,
            None,
            Some(end),
            NonZeroUsize::new(2),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    let bar = |time| json!({"t":time,"o":1,"h":1,"l":1,"c":1,"v":1});
    for page in 0..2 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["start"], "1970-01-01T00:00:00Z");
        assert_eq!(query["end"], end.to_string());
        assert_eq!(query["sort"], "desc");
        let rows = if page == 0 {
            assert_eq!(query["limit"], "3");
            vec![bar("2026-11-25T14:32:00Z"), bar("2026-11-25T14:31:00Z")]
        } else {
            assert_eq!(query["page_token"], "next");
            assert_eq!(query["limit"], "1");
            vec![bar("2026-11-25T14:30:00Z")]
        };
        let bars = if symbol == "SPY" {
            json!(rows)
        } else {
            json!({(symbol.clone()):rows})
        };
        reply
            .send((
                StatusCode::OK,
                Json(json!({"bars":bars,"next_page_token":(page == 0).then_some("next")})),
            ))
            .unwrap();
    }
    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected bars");
    };
    assert_eq!(response.start, None);
    assert_eq!(response.end, Some(end.into()));
    let [first, last] = response.data.as_ref() else {
        panic!("expected two closed bars");
    };
    assert_eq!(
        first.ts_init,
        iso8601_to_unix_nanos("2026-11-25T14:31:00Z").unwrap()
    );
    assert_eq!(last.ts_init, UnixNanos::from(end));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn latest_trades_preserve_equal_timestamps_across_pages_on_partial_failure() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let request_id = UUID4::new();
    client
        .request_trades(RequestTrades::new(
            InstrumentId::from("SPY.ALPACA"),
            None,
            None,
            NonZeroUsize::new(3),
            None,
            request_id,
            0.into(),
            None,
        ))
        .unwrap();

    for id in (0..=2).rev() {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["sort"], "desc");
        assert_eq!(query["start"], "1970-01-01T00:00:00Z");
        assert!(!query.contains_key("end"));
        if id == 0 {
            reply
                .send((StatusCode::TOO_MANY_REQUESTS, Json(Value::Null)))
                .unwrap();
        } else {
            let trade = json!({"i":id,"x":"P","p":690.10,"s":id,"t":"2026-11-25T15:00:00Z"});
            reply
                .send((
                    StatusCode::OK,
                    Json(json!({"trades":[trade],"next_page_token":id.to_string()})),
                ))
                .unwrap();
        }
    }
    let failure = history_failure(&mut events, request_id).await;
    assert!(failure.reason.contains("429"));
    let Some(DataResponse::Trades(response)) = failure.response else {
        panic!("expected partial trades");
    };
    let [first, last] = response.data.as_ref() else {
        panic!("expected both trades");
    };
    assert_eq!(first.size, nautilus_model::types::Quantity::from(1_u64));
    assert_eq!(last.size, nautilus_model::types::Quantity::from(2_u64));
}

#[rstest]
#[case::summer("2026-07-02T02:00:00Z", "2026-07-01T04:00:00Z")]
#[case::fall_transition("2026-11-01T20:00:00Z", "2026-11-01T04:00:00Z")]
#[case::winter("2026-11-25T20:00:00Z", "2026-11-25T05:00:00Z")]
#[tokio::test]
async fn end_only_quotes_start_at_new_york_midnight(
    #[case] end: Timestamp,
    #[case] midnight: &str,
) {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    client
        .request_quotes(RequestQuotes::new(
            InstrumentId::from("SPY.ALPACA"),
            None,
            Some(end),
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let query = history_query(&uri);
    assert_eq!(query["start"], midnight);
    assert_eq!(query["sort"], "asc");
    reply
        .send((StatusCode::OK, Json(json!({"quotes":[]}))))
        .unwrap();
    let Some(DataEvent::Response(DataResponse::Quotes(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected quotes");
    };
    assert_eq!(response.start, None);
    assert_eq!(response.end, Some(end.into()));
}

#[rstest]
#[case::boats_only(1)]
#[case::include_previous_sip(2)]
#[tokio::test]
async fn latest_quotes_page_across_a_withdrawal_within_the_ats_hour(#[case] limit: usize) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let end: Timestamp = "2026-12-29T01:00:02.736324491Z".parse().unwrap();
    let previous = "2026-12-29T01:00:02.534810994Z";
    client
        .request_quotes(RequestQuotes::new(
            InstrumentId::from("FDX.ALPACA"),
            None,
            Some(end),
            NonZeroUsize::new(limit),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    for page in 0..2 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["feed"], "boats");
        assert_eq!(query["start"], "2026-12-29T01:00:00Z");
        assert_eq!(query["end"], end.to_string());
        assert_eq!(query["sort"], "desc");
        let quote = if page == 0 {
            assert_eq!(query["limit"], limit.to_string());
            json!({"bp":250,"bs":15,"ap":0,"as":0,"t":end.to_string()})
        } else {
            assert_eq!(query["page_token"], "older");
            assert_eq!(query["limit"], (limit * 2).to_string());
            json!({"bp":250,"bs":15,"ap":321.31,"as":11,"t":previous})
        };
        let body = json!({"quotes":[quote], "next_page_token":(page == 0).then_some("older")});
        reply.send((StatusCode::OK, Json(body))).unwrap();
    }
    let earlier = "2026-12-29T00:59:56.068254479Z";
    if limit == 2 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["feed"], "sip");
        assert_eq!(query["end"], "2026-12-29T00:59:59.999999999Z");
        assert_eq!(query["limit"], "1");
        let quote = json!({"bp":315.86,"bs":40,"ap":316.90,"as":40,"t":earlier});
        reply
            .send((StatusCode::OK, Json(json!({"quotes":[quote]}))))
            .unwrap();
    }
    let Some(DataEvent::Response(DataResponse::Quotes(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical quotes");
    };
    assert_eq!(response.start, None);
    assert_eq!(response.end, Some(end.into()));
    assert_eq!(response.data.len(), limit);
    if limit == 2 {
        assert_eq!(
            response.data[0].ts_event,
            iso8601_to_unix_nanos(earlier).unwrap()
        );
    }
    assert_eq!(
        response.data[limit - 1].ts_event,
        iso8601_to_unix_nanos(previous).unwrap()
    );
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::sip_to_boats("SPY.ALPACA", "sip", "2026-12-19T00:59:59.99Z")]
#[case::boats_to_sip("TSLA.ALPACA", "boats", "2026-12-29T01:59:59.99Z")]
#[tokio::test]
async fn latest_trades_without_end_filter_the_next_session_before_counting(
    #[case] id: InstrumentId,
    #[case] feed: &str,
    #[case] now: UnixNanos,
) {
    let (client, mut requests, _events) = dual_feed_fixture().await;
    let mut spec = client
        .history(None, None, NonZeroUsize::new(1), None, None)
        .unwrap();
    spec.now = now;
    let rows = &stock_history_rows()[format!("{feed}_trades")];

    // The first trade arrived after the switch. The SIP record also has zero size.
    let respond = async {
        for page in 0..2 {
            let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
            let query = history_query(&uri);
            assert_eq!(query["feed"], feed);
            assert!(!query.contains_key("end"));
            assert_eq!(
                query.get("page_token").map(AsRef::as_ref),
                (page == 1).then_some("older")
            );
            let body =
                json!({"trades":[rows[page]], "next_page_token":(page == 0).then_some("older")});
            reply.send((StatusCode::OK, Json(body))).unwrap();
        }
    };
    let ids = [id];
    let ((trades, error), ()) = tokio::join!(trade_history(&client.market, &ids, &spec), respond);
    assert!(error.is_none(), "{error:?}");
    assert_eq!(trades.len(), 1);
    assert_eq!(
        trades[0].ts_event,
        rows[1]["t"].as_str().unwrap().parse::<UnixNanos>().unwrap()
    );
}

#[rstest]
#[case::friday_night("2026-12-19T01:30:00Z", &["boats", "sip"])]
#[case::saturday("2026-12-19T16:00:00Z", &["sip", "boats", "sip"])]
#[case::sunday_before_open("2026-12-21T00:59:59Z", &["sip", "boats", "sip", "boats"])]
#[tokio::test]
async fn latest_quotes_reach_friday_across_empty_sessions(
    #[case] end: Timestamp,
    #[case] feeds: &[&str],
) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    client
        .request_quotes(RequestQuotes::new(
            InstrumentId::from("SPY.ALPACA"),
            None,
            Some(end),
            NonZeroUsize::new(1),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();
    let rows = &stock_history_rows()["sip_quotes"];
    let friday: Timestamp = rows[0]["t"].as_str().unwrap().parse().unwrap();

    for &feed in feeds {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["feed"], feed);
        assert_eq!(query["limit"], "1");
        let quotes = if feed == "sip" && query["start"].parse::<Timestamp>().unwrap() <= friday {
            rows.clone()
        } else {
            json!([])
        };
        reply
            .send((StatusCode::OK, Json(json!({"quotes":quotes}))))
            .unwrap();
    }

    let Some(DataEvent::Response(DataResponse::Quotes(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected Friday's quote");
    };
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].ts_event, UnixNanos::from(friday));
}

#[rstest]
#[case::same_session("2026-12-29T02:00:00.010Z", false)]
#[case::across_maintenance("2026-12-29T00:59:59Z", true)]
#[tokio::test]
async fn latest_trades_only_request_overnight_data_that_can_displace_sip(
    #[case] older: &str,
    #[case] crosses: bool,
) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let end: Timestamp = "2026-12-29T02:00:00.100Z".parse().unwrap();
    client
        .request_trades(RequestTrades::new(
            InstrumentId::from("SPY.ALPACA"),
            None,
            Some(end),
            NonZeroUsize::new(2),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();
    let trade = |id, time| json!({"i":id,"x":"P","p":738.10,"s":1,"t":time});
    let newest = "2026-12-29T02:00:00.090Z";
    let overnight = "2026-12-29T01:59:59.999999999Z";
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let query = history_query(&uri);
    assert_eq!(query["feed"], "sip");
    assert_eq!(query["start"], "2026-12-29T02:00:00Z");
    assert_eq!(query["end"], end.to_string());
    let mut trades = vec![trade(3, newest)];
    if older.parse::<Timestamp>().unwrap() >= query["start"].parse::<Timestamp>().unwrap() {
        trades.push(trade(1, older));
    }
    let body = json!({"trades":trades});
    reply.send((StatusCode::OK, Json(body))).unwrap();
    if crosses {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["feed"], "boats");
        assert_eq!(query["start"], "2026-12-29T01:00:00Z");
        assert_eq!(query["end"], overnight);
        assert_eq!(query["limit"], "1");
        assert_eq!(query["sort"], "desc");
        reply
            .send((StatusCode::OK, Json(json!({"trades":[trade(2,overnight)]}))))
            .unwrap();
    }
    let Some(DataEvent::Response(DataResponse::Trades(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical trades");
    };
    let [first, last] = response.data.as_ref() else {
        panic!("expected two trades");
    };
    let expected = if crosses { overnight } else { older };
    assert_eq!(first.ts_event, iso8601_to_unix_nanos(expected).unwrap());
    assert_eq!(last.ts_event, iso8601_to_unix_nanos(newest).unwrap());
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::from_start(false)]
#[case::latest(true)]
#[tokio::test]
async fn limited_quotes_cross_sessions_with_only_the_remaining_count(#[case] latest: bool) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let start = (!latest).then(|| "2026-12-29T01:59:00Z".parse::<Timestamp>().unwrap());
    let end: Timestamp = if latest {
        "2026-12-29T02:00:00.1Z"
    } else {
        "2026-12-30T02:10:00Z"
    }
    .parse()
    .unwrap();
    client
        .request_quotes(RequestQuotes::new(
            InstrumentId::from("SPY.ALPACA"),
            start,
            Some(end),
            NonZeroUsize::new(2),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    let before = "2026-12-29T01:59:59.999999999Z";
    let after = "2026-12-29T02:00:00Z";
    let quote = |time| json!({"bp":738,"bs":40,"ap":739,"as":80,"t":time});
    let withdrawal = json!({"bp":738,"bs":40,"ap":0,"as":0,"t":"2026-12-29T02:00:00.010Z"});
    let pages = if latest {
        [
            (
                "sip",
                after,
                "2026-12-29T02:00:00.1Z",
                vec![withdrawal, quote(after)],
            ),
            ("boats", "2026-12-29T01:00:00Z", before, vec![quote(before)]),
        ]
    } else {
        [
            ("boats", "2026-12-29T01:59:00Z", before, vec![quote(before)]),
            (
                "sip",
                after,
                "2026-12-30T00:59:59.999999999Z",
                vec![quote(after)],
            ),
        ]
    };
    for (limit, (feed, from, to, quotes)) in ["2", "1"].into_iter().zip(pages) {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["sort"], if latest { "desc" } else { "asc" });
        assert_eq!(query["limit"], limit);
        assert_eq!(query["feed"], feed);
        assert_eq!(query["start"], from);
        assert_eq!(query["end"], to);
        reply
            .send((StatusCode::OK, Json(json!({"quotes":quotes}))))
            .unwrap();
    }

    let Some(DataEvent::Response(DataResponse::Quotes(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical quotes");
    };
    assert_eq!(response.start, start.map(UnixNanos::from));
    assert_eq!(response.end, Some(end.into()));
    let [first, last] = response.data.as_ref() else {
        panic!("expected both sessions");
    };
    assert_eq!(first.ts_event, iso8601_to_unix_nanos(before).unwrap());
    assert_eq!(last.ts_event, iso8601_to_unix_nanos(after).unwrap());
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[tokio::test]
async fn limited_quotes_keep_the_completed_session_when_the_next_feed_fails(
    #[values(false, true)] stop: bool,
) {
    let (mut client, mut requests, mut events) = dual_feed_fixture().await;
    let id = UUID4::new();
    let start = "2026-12-29T01:59:00Z".parse().unwrap();
    let end = "2026-12-29T02:01:00Z".parse().unwrap();
    client
        .request_quotes(RequestQuotes::new(
            InstrumentId::from("SPY.ALPACA"),
            Some(start),
            Some(end),
            NonZeroUsize::new(2),
            None,
            id,
            0.into(),
            None,
        ))
        .unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert_eq!(history_query(&uri)["feed"], "boats");
    let quote = json!({"bp":738,"bs":40,"ap":739,"as":80,"t":start.to_string()});
    reply
        .send((StatusCode::OK, Json(json!({"quotes":[quote]}))))
        .unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert_eq!(history_query(&uri)["feed"], "sip");
    if stop {
        client.stop().unwrap();
    } else {
        reply
            .send((StatusCode::TOO_MANY_REQUESTS, Json(Value::Null)))
            .unwrap();
    }

    let failure = history_failure(&mut events, id).await;
    assert!(
        failure
            .reason
            .contains(if stop { "stopped" } else { "429" })
    );
    let Some(DataResponse::Quotes(response)) = failure.response else {
        panic!("expected partial quotes");
    };
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].ts_event, UnixNanos::from(start));
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::quotes("quotes")]
#[case::trades("trades")]
#[tokio::test]
async fn limited_dual_feed_ticks_request_four_stocks_concurrently(#[case] kind: &str) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let ids = ["AAPL.ALPACA", "MSFT.ALPACA", "SPY.ALPACA", "TSLA.ALPACA"].map(InstrumentId::from);
    let start = Some("2026-12-16T17:10:00Z".parse().unwrap());
    let end = Some("2026-12-16T17:11:00Z".parse().unwrap());
    let limit = NonZeroUsize::new(20);
    let id = UUID4::new();

    if kind == "quotes" {
        client
            .request_quotes(RequestQuotes::new(
                ids,
                start,
                end,
                limit,
                None,
                id,
                0.into(),
                None,
            ))
            .unwrap();
    } else {
        client
            .request_trades(RequestTrades::new(
                ids,
                start,
                end,
                limit,
                None,
                id,
                0.into(),
                None,
            ))
            .unwrap();
    }

    let mut paths = Vec::new();
    for (uri, reply) in pending_history_requests(&mut requests, ids.len()).await {
        assert_eq!(history_query(&uri)["feed"], "sip");
        paths.push(uri.path().to_owned());
        reply
            .send((StatusCode::OK, Json(json!({(kind):[]}))))
            .unwrap();
    }
    paths.sort();
    assert_eq!(
        paths,
        ids.map(|id| format!("/v2/stocks/{}/{kind}", id.symbol))
    );
    let event = timeout(WAIT, events.recv()).await.unwrap().unwrap();
    assert!(matches!(event, DataEvent::Response(_)));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn overnight_equity_feed_does_not_reduce_option_trade_concurrency() {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let ids = [715, 716, 717, 718]
        .map(|strike| InstrumentId::from(format!("SPY261125C00{strike}000.ALPACA").as_str()));
    client
        .request_trades(RequestTrades::new(
            ids,
            Some("2026-11-25T18:00:00Z".parse().unwrap()),
            Some("2026-11-25T18:00:30Z".parse().unwrap()),
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    let mut replies = HashMap::new();
    for (uri, reply) in pending_history_requests(&mut requests, ids.len()).await {
        assert_eq!(uri.path(), "/v1beta1/options/trades");
        let query = history_query(&uri);
        assert!(!query.contains_key("feed"));
        replies.insert(query["symbols"].to_string(), reply);
    }
    for id in ids {
        let symbol = id.symbol.as_str();
        let trade = json!({"x":"I","c":"a","p":2.25,"s":1,"t":"2026-11-25T18:00:01Z"});
        let body = json!({"trades":{(symbol):[trade]}});
        replies
            .remove(symbol)
            .unwrap()
            .send((StatusCode::OK, Json(body)))
            .unwrap();
    }
    let Some(DataEvent::Response(DataResponse::Trades(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical trades");
    };
    assert_eq!(response.instrument_ids, ids);
    assert_eq!(response.data.len(), 4);
}

#[rstest]
#[case::before_maintenance("2026-12-29T01:00:00Z", "2026-12-29T00:59:00Z", "sip")]
#[case::last_ats_bar("2026-12-29T02:00:00Z", "2026-12-29T01:59:00Z", "boats")]
#[case::first_sip_bar("2026-12-29T02:01:00Z", "2026-12-29T02:00:00Z", "sip")]
#[tokio::test]
async fn single_close_bar_windows_query_only_the_opening_feed(
    #[case] close: Timestamp,
    #[case] open: &str,
    #[case] feed: &str,
) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let bar_type = BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
    client
        .request_bars(RequestBars::new(
            bar_type,
            Some(close),
            Some(close),
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let query = history_query(&uri);
    assert_eq!(query["feed"], feed);
    assert_eq!(query["start"], open);
    assert_eq!(query["end"], open);
    let body = json!({"bars":[{"t":open,"o":1,"h":1,"l":1,"c":1,"v":1}]});
    reply.send((StatusCode::OK, Json(body))).unwrap();
    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical bars");
    };
    assert_eq!(response.start, Some(close.into()));
    assert_eq!(response.end, Some(close.into()));
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].ts_init, UnixNanos::from(close));
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::first_overnight_suffices(61, 0, false, 64)]
#[case::next_overnight_needed(0, 0, true, 4)]
#[case::later_sip_bar_cannot_extend_the_cutoff(61, 1, false, 64)]
#[case::next_overnight_displaces_a_sip_bar(60, 2, true, 64)]
#[tokio::test]
async fn minute_bars_read_sip_and_only_the_first_overnight_concurrently(
    #[case] first_day: i64,
    #[case] second_day: i64,
    #[case] needs_second_overnight: bool,
    #[case] expected_count: usize,
) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    client
        .request_bars(RequestBars::new(
            BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL"),
            Some("2026-12-29T00:58:00Z".parse().unwrap()),
            Some("2026-12-30T04:00:00Z".parse().unwrap()),
            NonZeroUsize::new(64),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    // Add SIP bars after each overnight session to place the cutoff on either side of the second
    let mut rows = stock_history_rows();
    let sip = rows["sip_bars"].as_array_mut().unwrap();
    for (open, count) in [
        ("2026-12-29T02:00:00Z", first_day),
        ("2026-12-30T02:00:00Z", second_day),
    ] {
        let first: Timestamp = open.parse().unwrap();
        for minute in 0..count {
            let mut bar = sip[0].clone();
            bar["t"] = json!((first + jiff::SignedDuration::from_mins(minute)).to_string());
            sip.push(bar);
        }
    }

    for (uri, reply) in pending_history_requests(&mut requests, 2).await {
        let query = history_query(&uri);
        let feed = &query["feed"];
        assert_eq!(query["limit"], "64");
        let body = match feed.as_ref() {
            "sip" => {
                assert_eq!(query["start"], "2026-12-29T00:57:00Z");
                assert_eq!(query["end"], "2026-12-30T03:59:00Z");
                json!({"bars":rows["sip_bars"]})
            }
            "boats" => {
                assert_eq!(query["start"], "2026-12-29T01:00:00Z");
                assert_eq!(query["end"], "2026-12-29T01:59:59.999999999Z");
                json!({"bars":[rows["boats_bars"][0]]})
            }
            _ => panic!("unexpected feed {feed}"),
        };
        reply.send((StatusCode::OK, Json(body))).unwrap();
    }

    if needs_second_overnight {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["feed"], "boats");
        assert_eq!(query["start"], "2026-12-30T01:00:00Z");
        assert_eq!(query["end"], "2026-12-30T01:59:59.999999999Z");
        assert_eq!(query["limit"], "63");
        let mut next = rows["boats_bars"][0].clone();
        next["t"] = json!("2026-12-30T01:56:00Z");
        reply
            .send((StatusCode::OK, Json(json!({"bars":[next]}))))
            .unwrap();
    }

    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical bars");
    };
    let times: Vec<_> = response.data.iter().map(|bar| bar.ts_event).collect();
    assert_eq!(times.len(), expected_count);
    assert!(times.is_sorted());
    assert_eq!(
        times[..3],
        [
            "2026-12-29T00:57:00Z",
            "2026-12-29T00:59:00Z",
            "2026-12-29T01:56:00Z"
        ]
        .map(|t| iso8601_to_unix_nanos(t).unwrap())
    );
    let last = if needs_second_overnight {
        "2026-12-30T01:56:00Z"
    } else {
        "2026-12-29T03:00:00Z"
    };
    assert_eq!(
        times.last().copied(),
        Some(iso8601_to_unix_nanos(last).unwrap())
    );
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn multi_session_bars_exclude_boats_at_the_sip_boundary() {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    client
        .request_bars(RequestBars::new(
            BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL"),
            Some("2026-12-29T01:01:00Z".parse().unwrap()),
            Some("2026-12-30T01:01:00Z".parse().unwrap()),
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    // Both BOATS bars are in the REST window, but the 02:00 UTC bar belongs to SIP
    for (uri, reply) in pending_history_requests(&mut requests, 2).await {
        let query = history_query(&uri);
        let body = match query["feed"].as_ref() {
            "boats" => {
                assert_eq!(query["start"], "2026-12-29T01:00:00Z");
                assert_eq!(query["end"], "2026-12-30T01:00:00Z");
                json!({"bars":stock_history_rows()["boats_bars"]})
            }
            "sip" => json!({"bars":[]}),
            feed => panic!("unexpected feed {feed}"),
        };
        reply.send((StatusCode::OK, Json(body))).unwrap();
    }

    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical bars");
    };
    let [bar] = response.data.as_ref() else {
        panic!("expected only the BOATS bar before the switch");
    };
    assert_eq!(
        bar.ts_event,
        iso8601_to_unix_nanos("2026-12-29T01:56:00Z").unwrap()
    );
}

#[tokio::test]
async fn historical_bars_clip_each_page_before_counting_the_limit() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let bar_type = nautilus_model::data::BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
    let start = "2026-11-25T14:31:00.000000001Z".parse().unwrap();
    let end = "2026-11-25T14:32:00Z".parse().unwrap();
    client
        .request_bars(RequestBars::new(
            bar_type,
            Some(start),
            Some(end),
            NonZeroUsize::new(1),
            None,
            UUID4::new(),
            0.into(),
            None,
        ))
        .unwrap();

    let bar = |time| json!({"t":time,"o":1,"h":1,"l":1,"c":1,"v":1});
    let (_, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let early = json!({"bars":[bar("2026-11-25T14:30:00Z")],"next_page_token":"next"});
    reply.send((StatusCode::OK, Json(early))).unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(uri.query().unwrap().contains("page_token=next"));
    let body = json!({"bars":[bar("2026-11-25T14:31:00Z")],"next_page_token":"unused"});
    reply.send((StatusCode::OK, Json(body))).unwrap();
    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected historical bars");
    };
    assert_eq!(response.data.len(), 1);
    assert_eq!(response.data[0].ts_init, UnixNanos::from(end));
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::dual_source(None)]
#[case::explicit_boats(Some("boats"))]
#[tokio::test]
async fn historical_stock_bars_select_feeds_before_counting_the_limit(
    #[case] explicit_feed: Option<&str>,
) {
    let (client, mut requests, mut events) = dual_feed_fixture().await;
    let bar_type = nautilus_model::data::BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
    let params = explicit_feed.map(|feed| Params::new([("feed".to_owned(), json!(feed))].into()));
    client
        .request_bars(RequestBars::new(
            bar_type,
            Some("2026-12-07T20:00:00-05:00".parse().unwrap()),
            Some("2026-12-08T20:30:00-05:00".parse().unwrap()),
            NonZeroUsize::new(2),
            None,
            UUID4::new(),
            0.into(),
            params,
        ))
        .unwrap();

    let ats_minute = "2026-12-07T20:59:00-05:00";
    let overlap_minute = "2026-12-07T21:00:00-05:00";
    let bar = |time, price| json!({"o":price,"h":price,"l":price,"c":price,"v":1,"t":time});

    // The first SIP minute is empty, the next two sessions contribute one bar each
    let pages = if explicit_feed.is_some() {
        vec![(
            "boats",
            "2026-12-08T00:59:00Z",
            "2026-12-09T01:30:00Z",
            "2",
            vec![bar(ats_minute, 101), bar(overlap_minute, 102)],
        )]
    } else {
        vec![
            (
                "sip",
                "2026-12-08T00:59:00Z",
                "2026-12-08T00:59:59.999999999Z",
                "2",
                vec![],
            ),
            (
                "boats",
                "2026-12-08T01:00:00Z",
                "2026-12-08T01:59:59.999999999Z",
                "2",
                vec![bar(ats_minute, 101)],
            ),
            (
                "sip",
                "2026-12-08T02:00:00Z",
                "2026-12-09T00:59:59.999999999Z",
                "1",
                vec![bar(overlap_minute, 100)],
            ),
        ]
    };
    for (feed, start, end, limit, bars) in pages {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        assert_eq!(uri.path(), "/v2/stocks/SPY/bars");
        let query = history_query(&uri);
        assert_eq!(query["feed"], feed);
        assert_eq!(query["start"], start);
        assert_eq!(query["end"], end);
        assert_eq!(query["limit"], limit);
        reply
            .send((StatusCode::OK, Json(json!({"bars":bars}))))
            .unwrap();
    }

    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("Expected historical SPY bars");
    };
    let [ats, overlap] = response.data.as_ref() else {
        panic!("Expected one bar per minute");
    };
    assert_eq!(ats.ts_event, iso8601_to_unix_nanos(ats_minute).unwrap());
    assert_eq!(
        overlap.ts_event,
        iso8601_to_unix_nanos(overlap_minute).unwrap()
    );
    assert_eq!(ats.close.to_string(), "101.0000");
    assert_eq!(
        overlap.close.to_string(),
        if explicit_feed.is_some() {
            "102.0000"
        } else {
            "100.0000"
        }
    );
    assert!(requests.try_recv().is_err());
}

#[rstest]
#[case::stop("stop")]
#[case::reset("reset")]
#[case::dispose("dispose")]
#[case::disconnect("disconnect")]
#[tokio::test]
async fn shutdown_keeps_completed_pages_across_symbols(#[case] shutdown: &str) {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let ids = [
        InstrumentId::from("SPY.ALPACA"),
        InstrumentId::from("AAPL.ALPACA"),
    ];
    let id = UUID4::new();
    client
        .request_trades(RequestTrades::new(
            ids,
            None,
            None,
            None,
            None,
            id,
            0.into(),
            None,
        ))
        .unwrap();

    for (uri, reply) in pending_history_requests(&mut requests, 2).await {
        let time = if uri.path().contains("SPY") {
            "2026-11-25T15:00:02Z"
        } else {
            "2026-11-25T15:00:01Z"
        };
        let page =
            json!({"trades":[{"i":1,"x":"P","p":690.10,"s":2,"t":time}],"next_page_token":"next"});
        reply.send((StatusCode::OK, Json(page))).unwrap();
    }

    // Both second requests prove the first pages have been consumed
    let held = pending_history_requests(&mut requests, 2).await;
    for (uri, _) in &held {
        assert_eq!(history_query(uri)["page_token"], "next");
    }
    match shutdown {
        "stop" => client.stop(),
        "reset" => client.reset(),
        "dispose" => client.dispose(),
        "disconnect" => client.disconnect().await,
        _ => unreachable!(),
    }
    .unwrap();

    let failure = history_failure(&mut events, id).await;
    assert_eq!(failure.reason, "Alpaca data client stopped");
    let Some(DataResponse::Trades(response)) = failure.response else {
        panic!("expected both completed pages");
    };
    assert_eq!(response.correlation_id, id);
    assert_eq!(response.instrument_ids, ids);
    assert_eq!(response.data.len(), 2);
    assert_eq!(response.data[0].instrument_id, ids[1]);
    assert_eq!(response.data[1].instrument_id, ids[0]);
    drop(held);
    client.disconnect().await.unwrap();
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn historical_trades_keep_prior_pages_and_other_symbols_on_rate_limit() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let stock = InstrumentId::from("SPY.ALPACA");
    let option = InstrumentId::from("SPY261127C00690000.ALPACA");
    let start: Timestamp = "2026-11-25T15:00:00Z".parse().unwrap();
    let end: Timestamp = "2026-11-25T15:01:00Z".parse().unwrap();
    let request_id = UUID4::new();
    let client_id = ClientId::from("ALPACA-DATA");
    let params = Params::new([("update_catalog".to_owned(), json!(true))].into());

    client
        .request_trades(RequestTrades::new(
            [option, stock],
            Some(start),
            Some(end),
            None,
            Some(client_id),
            request_id,
            0.into(),
            Some(params.clone()),
        ))
        .unwrap();

    for _ in 0..3 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let (status, body) = match uri.path() {
            "/v2/stocks/SPY/trades" => (
                StatusCode::OK,
                json!({"trades":[
                    {"i":1,"x":"P","p":690.10,"s":2,"t":"2026-11-25T15:00:01Z"}
                ]}),
            ),
            "/v1beta1/options/trades" if uri.query().unwrap().contains("page_token=next") => (
                StatusCode::TOO_MANY_REQUESTS,
                json!({"message":"rate limit"}),
            ),
            "/v1beta1/options/trades" => (
                StatusCode::OK,
                json!({
                    "trades":{(option.symbol.as_str()):[
                        {"x":"I","c":"a","p":15.88,"s":1,"t":"2026-11-25T15:00:02Z"}
                    ]},"next_page_token":"next"
                }),
            ),
            path => panic!("Unexpected path {path}"),
        };
        reply.send((status, Json(body))).unwrap();
    }

    let failure = history_failure(&mut events, request_id).await;
    let Some(DataResponse::Trades(response)) = failure.response else {
        panic!("Expected both the option and stock trades");
    };
    assert!(failure.reason.contains("429"));
    assert!(failure.reason.contains(option.symbol.as_str()));
    assert_eq!(response.correlation_id, request_id);
    assert_eq!(response.client_id, client_id);
    assert_eq!(response.instrument_ids, [option, stock]);
    assert_eq!(response.start, Some(start.into()));
    assert_eq!(response.end, Some(end.into()));
    assert_eq!(response.params, Some(params));
    assert_eq!(response.data.len(), 2);
    assert_eq!(response.data[0].instrument_id, stock);
    assert_eq!(response.data[1].instrument_id, option);
    assert!(response.data[0].ts_event < response.data[1].ts_event);
    drop(client);
    assert!(events.try_recv().is_err());
}

#[rstest]
#[tokio::test]
async fn historical_bars_keep_valid_rows_and_the_first_error_in_feed_order(
    #[values(false, true)] stop: bool,
) {
    let (mut client, mut requests, mut events) = dual_feed_fixture().await;
    let bar_type = BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
    let request_id = UUID4::new();

    let request = RequestBars::new(
        bar_type,
        Some("2026-12-15T01:00:00Z".parse().unwrap()),
        Some("2026-12-15T16:00:00Z".parse().unwrap()),
        None,
        None,
        request_id,
        0.into(),
        None,
    );
    client.request_bars(request).unwrap();

    // Reply to the second feed first
    let mut sip = None;

    for _ in 0..2 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();

        if uri.query().unwrap().contains("feed=sip") {
            sip = Some(reply);
        } else {
            reply
                .send((StatusCode::BAD_GATEWAY, Json(Value::Null)))
                .unwrap();
        }
    }

    let page = json!({"bars":[
        {"t":"2026-12-15T15:00:00Z","o":1,"h":1,"l":1,"c":1,"v":2},
        {"t":"2026-12-15T15:01:00Z","o":2,"h":2,"l":2,"c":2},
        {"t":"2026-12-15T15:02:00Z","o":3,"h":3,"l":3,"c":3,"v":4}
    ],"next_page_token":stop.then_some("next")});
    sip.unwrap().send((StatusCode::OK, Json(page))).unwrap();
    let _held = if stop {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        assert_eq!(history_query(&uri)["page_token"], "next");
        client.stop().unwrap();
        Some(reply)
    } else {
        None
    };

    let failure = history_failure(&mut events, request_id).await;
    let Some(DataResponse::Bars(response)) = failure.response else {
        panic!("Expected the bars around the missing volume");
    };
    assert!(failure.reason.contains("feed=sip"));
    assert!(failure.reason.contains("Missing Alpaca bar volume"));
    assert!(!failure.reason.contains("502"));
    assert_eq!(response.correlation_id, request_id);
    assert_eq!(response.bar_type, bar_type);
    assert_eq!(response.data.len(), 2);
    assert_eq!(response.data[0].close.to_string(), "1.0000");
    assert_eq!(response.data[1].close.to_string(), "3.0000");
}

#[tokio::test]
async fn merges_paginated_option_and_stock_trades_through_the_data_client() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let stock = InstrumentId::from("SPY.ALPACA");
    let contract = InstrumentId::from("SPY261127C00690000.ALPACA");
    let symbol = contract.symbol.as_str();
    let start = "2026-11-25T15:00:00Z";
    let end = "2026-11-25T15:01:00Z";
    let request_id = UUID4::new();
    client
        .request_trades(RequestTrades::new(
            vec![stock, contract],
            Some(start.parse().unwrap()),
            Some(end.parse().unwrap()),
            NonZeroUsize::new(3),
            None,
            request_id,
            0.into(),
            None,
        ))
        .unwrap();
    for _ in 0..3 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let query = history_query(&uri);
        assert_eq!(query["start"], start);
        assert_eq!(query["end"], end);
        assert_eq!(query["sort"], "asc");
        let body = match uri.path() {
            "/v2/stocks/SPY/trades" => {
                assert_eq!(query["feed"], "sip");
                json!({"trades":[{"i":1,"x":"P","p":690.10,"s":2,"t":"2026-11-25T15:00:01Z"}]})
            }
            "/v1beta1/options/trades" => {
                assert_eq!(query["symbols"], symbol);
                assert!(!query.contains_key("feed"));
                if query.contains_key("page_token") {
                    assert_eq!(query["page_token"], "next");
                    assert_eq!(query["limit"], "2");
                    json!({"trades":{(symbol):[
                        {"x":"I","c":"a","p":15.14,"s":1,"t":"2026-11-25T15:00:02Z"},
                        {"x":"I","c":"a","p":15.12,"s":1,"t":"2026-11-25T15:00:03Z"}
                    ]}})
                } else {
                    assert_eq!(query["limit"], "3");
                    json!({"trades":{(symbol):[
                        {"x":"I","c":"a","p":15.88,"s":1,"t":"2026-11-25T15:00:00.123456789Z"}
                    ]},"next_page_token":"next"})
                }
            }
            path => panic!("unexpected path {path}"),
        };
        reply.send((StatusCode::OK, Json(body))).unwrap();
    }
    let Some(DataEvent::Response(DataResponse::Trades(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected a trades response");
    };
    assert_eq!(response.correlation_id, request_id);
    let rows = response.data.as_ref();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        [
            rows[0].instrument_id,
            rows[1].instrument_id,
            rows[2].instrument_id
        ],
        [contract, stock, contract]
    );
    assert!(
        rows.windows(2)
            .all(|pair| pair[0].ts_event < pair[1].ts_event)
    );
    assert_eq!(
        rows[0].ts_event,
        "2026-11-25T15:00:00.123456789Z"
            .parse::<nautilus_core::UnixNanos>()
            .unwrap()
    );
}

#[tokio::test]
async fn retrieves_option_bars_and_rejects_historical_option_quotes_and_feed_overrides() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let id = InstrumentId::from("SPY261127C00690000.ALPACA");
    let bar_type = "SPY261127C00690000.ALPACA-1-MINUTE-LAST-EXTERNAL"
        .parse::<nautilus_model::data::BarType>()
        .unwrap();
    let quotes = RequestQuotes::new(id, None, None, None, None, UUID4::new(), 0.into(), None);
    assert!(
        client
            .request_quotes(quotes)
            .unwrap_err()
            .to_string()
            .contains("historical option quotes")
    );
    let request = |params| {
        RequestBars::new(
            bar_type,
            None,
            None,
            None,
            None,
            UUID4::new(),
            0.into(),
            params,
        )
    };
    let explicit_feed = Params::new([("feed".to_owned(), json!("opra"))].into());
    assert!(
        client
            .request_bars(request(Some(explicit_feed)))
            .unwrap_err()
            .to_string()
            .contains("feed override")
    );
    client.request_bars(request(None)).unwrap();
    let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert_eq!(uri.path(), "/v1beta1/options/bars");
    let query = history_query(&uri);
    assert_eq!(query["symbols"], id.symbol.as_str());
    assert_eq!(query["timeframe"], "1Min");
    assert!(!query.contains_key("feed"));
    let response = json!({"bars":{(id.symbol.as_str()):[
        {"o":15.88,"h":15.88,"l":15.14,"c":15.14,"v":3,"t":"2026-11-25T15:00:00Z"}
    ]}});
    reply.send((StatusCode::OK, Json(response))).unwrap();
    let Some(DataEvent::Response(DataResponse::Bars(response))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("expected a bars response");
    };
    let [bar] = response.data.as_ref() else {
        panic!("expected one bar")
    };
    assert_eq!(bar.bar_type, bar_type);
    assert_eq!(
        bar.ts_event,
        "2026-11-25T15:00:00Z"
            .parse::<nautilus_core::UnixNanos>()
            .unwrap()
    );
    assert_eq!(
        bar.ts_init,
        "2026-11-25T15:01:00Z"
            .parse::<nautilus_core::UnixNanos>()
            .unwrap()
    );
}

mod indices;

#[rstest]
#[case(json!({}), true, &[])]
#[case(json!({"load_symbols":null}), true, &[])]
#[case(json!({"load_symbols":[]}), false, &[])]
#[case(json!({"load_symbols":["SPY"]}), false, &["SPY.ALPACA"])]
fn equity_preload_scope(
    #[case] config: Value,
    #[case] all_equities: bool,
    #[case] expected: &[&str],
) {
    let config: AlpacaDataClientConfig = serde_json::from_value(config).unwrap();
    let scope = RefreshScope::configured(&config).unwrap();
    assert_eq!(scope.all_equities, all_equities);
    assert_eq!(
        scope.ids,
        expected.iter().map(|id| InstrumentId::from(*id)).collect()
    );
}
