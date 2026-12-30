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

use axum::{
    Json, Router,
    extract::Path,
    http::{StatusCode, Uri},
    routing::get,
};
use futures_util::SinkExt;
use nautilus_common::{live::runner::set_data_event_sender, messages::data::SubscriptionError};
use nautilus_core::datetime::iso8601_to_unix_nanos;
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
        let subscribe = |ids: Vec<InstrumentId>| {
            SubscribeInstrumentStatus::new(
                ids,
                None,
                Some(*ALPACA),
                UUID4::new(),
                0.into(),
                None,
                None,
            )
        };
        let option = InstrumentId::from("SPY270115C00650000.ALPACA");
        assert!(
            client
                .subscribe_instrument_status(subscribe(vec![id, option]))
                .is_err()
        );
        assert!(client.subscriptions.borrow().symbols().next().is_none());
        assert!(
            client
                .option_subscriptions
                .borrow()
                .symbols()
                .next()
                .is_none()
        );
        client
            .subscribe_instrument_status(subscribe(vec![id]))
            .unwrap();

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
    for _ in 0..2 {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let quote = match uri.path() {
            "/v2/stocks/AAPL/quotes" => {
                json!({"bp":0,"bs":0,"ap":3.10,"as":5,"t":"2026-11-25T15:00:00Z"})
            }
            "/v2/stocks/SPY/quotes" => {
                json!({"bp":2.4,"bs":5,"ap":2.4,"as":5,"t":"2026-11-25T15:00:01Z"})
            }
            path => panic!("unexpected path {path}"),
        };
        let body = json!({"quotes":[quote], "next_page_token":"unused"});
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
        let query: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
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
    let request = RequestBars::new(
        bar_type,
        None,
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
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    cfg.overnight_feed = Some(crate::common::enums::AlpacaOvernightFeed::Boats);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let bar_type = nautilus_model::data::BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
    let params = explicit_feed.map(|feed| Params::new([("feed".to_owned(), json!(feed))].into()));
    client
        .request_bars(RequestBars::new(
            bar_type,
            Some("2026-12-06T21:00:00-05:00".parse().unwrap()),
            Some("2026-12-06T21:01:00-05:00".parse().unwrap()),
            NonZeroUsize::new(2),
            None,
            UUID4::new(),
            0.into(),
            params,
        ))
        .unwrap();

    let ats_minute = "2026-12-06T20:59:00-05:00";
    let overlap_minute = "2026-12-06T21:00:00-05:00";
    let bar = |time, price| json!({"o":price,"h":price,"l":price,"c":price,"v":1,"t":time});
    for _ in 0..if explicit_feed.is_some() { 1 } else { 3 } {
        let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        assert_eq!(uri.path(), "/v2/stocks/SPY/bars");
        let query: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
        assert_eq!(query["start"], "2026-12-07T01:59:00Z");
        assert_eq!(query["end"], "2026-12-07T02:01:00Z");
        let expected_limit = if query.contains_key("page_token") {
            "10000"
        } else {
            "2"
        };
        assert_eq!(query["limit"], expected_limit);
        let body = match (
            query["feed"].as_ref(),
            query.get("page_token").map(AsRef::as_ref),
        ) {
            ("sip", None) => json!({"bars":[bar(ats_minute, 99)],"next_page_token":"overlap"}),
            ("sip", Some("overlap")) => json!({"bars":[bar(overlap_minute, 100)]}),
            ("boats", None) => json!({"bars":[bar(ats_minute, 101),bar(overlap_minute, 102)]}),
            pair => panic!("Unexpected feed and cursor {pair:?}"),
        };
        reply.send((StatusCode::OK, Json(body))).unwrap();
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

#[tokio::test]
async fn historical_bars_keep_valid_rows_and_the_first_error_in_feed_order() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    cfg.overnight_feed = Some(AlpacaOvernightFeed::Boats);
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let bar_type = BarType::from("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL");
    let request_id = UUID4::new();

    let request = RequestBars::new(bar_type, None, None, None, None, request_id, 0.into(), None);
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
    ]});
    sip.unwrap().send((StatusCode::OK, Json(page))).unwrap();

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
        let query: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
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
    let query: std::collections::HashMap<_, _> =
        url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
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
