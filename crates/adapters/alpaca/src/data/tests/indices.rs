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

use super::*;
use crate::{
    request_index_values, request_latest_index_bars, request_latest_index_values,
    request_latest_stock_trades,
};

#[tokio::test]
async fn index_prices_and_bars_recover_independently_of_equity_bars() {
    timeout(Duration::from_secs(15), exercise_index_recovery())
        .await
        .expect("Index stream timed out");
}

async fn exercise_index_recovery() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
    cfg.index_symbols = vec!["VIX".into()];
    let mut client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();

    let broker = async {
        let (uri, reply) = requests.recv().await.unwrap();
        assert_eq!(uri.path(), "/v2/assets");
        reply.send((StatusCode::OK, Json(json!([])))).unwrap();
        let equity = accept_stock_socket(&ws).await;
        let indices = accept_stock_socket(&ws).await;
        (equity, indices)
    };

    let (connected, (mut equity, mut indices)) = tokio::join!(client.connect(), broker);
    connected.unwrap();
    let vix = InstrumentId::from("VIX.ALPACA");
    let spy = InstrumentId::from("SPY.ALPACA");
    let definition = next_instrument(&mut events).await;
    assert_eq!(definition.id(), vix);
    assert!(matches!(definition, InstrumentAny::IndexInstrument(_)));
    let bar_type = BarType::from("VIX.ALPACA-1-MINUTE-INDEX-EXTERNAL");
    let e = client
        .subscribe_index_prices(SubscribeIndexPrices::new(
            [spy, vix],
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
    assert_eq!(e.instrument_ids_accepted, [vix]);
    let frame = indices.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
        json!({"action":"subscribe","values":["VIX"]})
    );
    indices
        .send(Message::text(
            r#"[{"T":"subscription","values":["VIX"],"bars":[]}]"#,
        ))
        .await
        .unwrap();

    let e = client
        .subscribe_bars(SubscribeBars::new(
            [live_bar_type(spy), live_bar_type(vix), bar_type],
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
    assert_eq!(e.bar_types_accepted, [live_bar_type(spy), bar_type]);
    let frame = equity.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
        json!({"action":"subscribe","bars":["SPY"]})
    );
    let frame = indices.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
        json!({"action":"subscribe","bars":["VIX"]})
    );
    indices.send(Message::text(r#"[{"T":"subscription","values":["VIX"],"bars":["VIX"],"dailyBars":[],"updatedBars":[]},
            {"T":"v","S":"VIX","v":24.36012345,"t":"2026-12-16T13:13:31.367200001Z"},
            {"T":"b","S":"VIX","o":22.49,"h":22.49,"l":22.48,"c":22.48,"t":"2026-12-16T13:12:00Z"}]"#)).await.unwrap();

    let Some(DataEvent::Data(Data::IndexPrice(update))) = events.recv().await else {
        panic!("Expected index price");
    };

    assert_eq!(update.instrument_id, vix);
    assert_eq!(update.value.to_string(), "24.36012345");
    assert_eq!(
        update.ts_event,
        iso8601_to_unix_nanos("2026-12-16T13:13:31.367200001Z").unwrap()
    );

    let Some(DataEvent::Data(Data::Bar(bar))) = events.recv().await else {
        panic!("Expected an index bar");
    };

    assert_eq!(bar.bar_type, bar_type);
    assert_eq!(bar.volume.as_decimal(), rust_decimal::Decimal::ZERO);
    client
        .unsubscribe_bars(&UnsubscribeBars::new(
            bar_type,
            None,
            Some(*ALPACA),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    let frame = indices.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
        json!({"action":"unsubscribe","bars":["VIX"]})
    );

    // Reconnect before the release is acknowledged
    drop(indices);
    let mut indices = accept_stock_socket(&ws).await;
    let frame = indices.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
        json!({"action":"subscribe","values":["VIX"]})
    );
    client
        .unsubscribe_index_prices(&UnsubscribeIndexPrices::new(
            vix,
            None,
            Some(*ALPACA),
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    indices
        .send(Message::text(
            r#"[{"T":"subscription","values":["VIX"],"bars":[]}]"#,
        ))
        .await
        .unwrap();
    let frame = indices.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
        json!({"action":"unsubscribe","values":["VIX"]})
    );
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn historical_index_bars_use_points_and_filter_by_close() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    cfg.index_symbols = vec!["SPX".into()];
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let bar_type = BarType::from("SPX.ALPACA-5-MINUTE-INDEX-EXTERNAL");
    let close: Timestamp = "2026-12-17T15:05:00Z".parse().unwrap();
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
    assert_eq!(uri.path(), "/v1beta1/indices/bars");
    let q: std::collections::HashMap<_, _> =
        url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
    assert_eq!(q["symbols"], "SPX");
    assert_eq!(q["timeframe"], "5Min");
    assert_eq!(q["start"], "2026-12-17T15:00:00Z");
    assert!(!q.contains_key("feed"));
    reply
        .send((
            StatusCode::OK,
            Json(json!({"bars":{"SPX":[
        {"t":"2026-12-17T15:00:00Z","o":6980,"h":6981,"l":6979,"c":6980.15},
        {"t":"2026-12-17T15:05:00Z","o":6980,"h":6982,"l":6979,"c":6981}
    ]},"next_page_token":null})),
        ))
        .unwrap();

    let Some(DataEvent::Response(DataResponse::Bars(r))) =
        timeout(WAIT, events.recv()).await.unwrap()
    else {
        panic!("Expected index history");
    };

    assert_eq!(r.data.len(), 1);
    assert_eq!(r.data[0].bar_type, bar_type);
    assert_eq!(r.data[0].close.to_string(), "6980.15");
    assert_eq!(r.data[0].ts_init, UnixNanos::from(close));
}

#[tokio::test]
async fn latest_prices_use_native_endpoints_and_propagate_entitlement_errors() {
    let (mut cfg, mut requests, _) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let broker = async {
        for (path, symbols, status, response) in [
            (
                "/v2/stocks/trades/latest",
                "SPY",
                StatusCode::OK,
                json!({"trades":{"SPY":{"t":"2026-12-16T13:13:31Z","x":"V","i":42,"p":681.125,"s":100}}}),
            ),
            (
                "/v1beta1/indices/latest/values",
                "VIX,SPX",
                StatusCode::OK,
                json!({"values":{"VIX":{"v":24.36,"t":"2026-12-16T13:13:31.3672Z"}}}),
            ),
            (
                "/v1beta1/indices/latest/bars",
                "VIX",
                StatusCode::OK,
                json!({"bars":{"VIX":{"o":22.49,"h":22.49,"l":22.48,"c":22.48,"t":"2026-12-16T13:12:00Z"}}}),
            ),
            (
                "/v1beta1/indices/latest/values",
                "VIX",
                StatusCode::FORBIDDEN,
                json!({"message":"insufficient grants"}),
            ),
        ] {
            let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
            assert_eq!(uri.path(), path);
            let q: std::collections::HashMap<_, _> =
                url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
            assert_eq!(q["symbols"], symbols);
            assert_eq!(
                q.get("feed").map(|feed| feed.as_ref()),
                (symbols == "SPY").then_some("sip")
            );
            reply.send((status, Json(response))).unwrap();
        }
    };
    let client = async {
        let trades = request_latest_stock_trades(&cfg, &["SPY".into()])
            .await
            .unwrap();
        assert_eq!(trades["SPY"].price.to_string(), "681.1250");
        let values = request_latest_index_values(&cfg, &["VIX".into(), "SPX".into()])
            .await
            .unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(values["VIX"].value.to_string(), "24.36");
        let bars = request_latest_index_bars(&cfg, &["VIX".into()])
            .await
            .unwrap();
        assert_eq!(
            bars["VIX"].bar_type,
            BarType::from("VIX.ALPACA-1-MINUTE-INDEX-EXTERNAL")
        );
        assert_eq!(bars["VIX"].close.to_string(), "22.48");
        let error = request_latest_index_values(&cfg, &["VIX".into()])
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("403"), "{error:#}");
    };
    tokio::join!(client, broker);
}

#[tokio::test]
async fn index_values_follow_page_tokens_and_stop_at_the_requested_limit() {
    let (mut cfg, mut requests, _) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let start = "2026-12-16T13:13:31Z";
    let end = "2026-12-16T13:13:46Z";
    let broker = async {
        for (t, v, limit, token) in [(start, 24, "2", None), (end, 25, "1", Some("p2"))] {
            let (uri, reply) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
            assert_eq!(uri.path(), "/v1beta1/indices/values");
            let q: std::collections::HashMap<_, _> =
                url::form_urlencoded::parse(uri.query().unwrap().as_bytes()).collect();
            assert_eq!(q["symbols"], "VIX");
            assert_eq!(q["start"], start);
            assert_eq!(q["end"], end);
            assert_eq!(q["sort"], "asc");
            assert_eq!(q["limit"], limit);
            assert_eq!(q.get("page_token").map(|page| page.as_ref()), token);
            reply
                .send((
                    StatusCode::OK,
                    Json(json!({"values":{"VIX":[{"t":t,"v":v}]},"next_page_token":"p2"})),
                ))
                .unwrap();
        }
    };
    let query = request_index_values(
        &cfg,
        "VIX",
        start.parse().unwrap(),
        end.parse().unwrap(),
        NonZeroUsize::new(2),
    );
    let (result, ()) = tokio::join!(query, broker);
    let values = result.unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0].value.to_string(), "24.00");
    assert_eq!(values[1].value.to_string(), "25.00");
    assert_eq!(values[1].ts_event, values[1].ts_init);
}

#[tokio::test]
async fn standalone_index_values_return_an_error_after_a_successful_page() {
    let (mut cfg, mut requests, _) = fixture().await;
    cfg.base_url_http.clone_from(&cfg.base_url_http_trading);
    let start: Timestamp = "2026-12-16T13:13:31Z".parse().unwrap();
    let end: Timestamp = "2026-12-16T13:13:46Z".parse().unwrap();
    let broker = async {
        let (_, first) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        let page = json!({"values":{"VIX":[{"t":start,"v":24}]},"next_page_token":"p2"});
        first.send((StatusCode::OK, Json(page))).unwrap();
        let (_, second) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        second
            .send((StatusCode::BAD_GATEWAY, Json(Value::Null)))
            .unwrap();
    };

    let query = request_index_values(&cfg, "VIX", start, end, None);
    let (result, ()) = tokio::join!(query, broker);
    let e = result.unwrap_err();
    assert!(format!("{e:#}").contains("502"), "{e:#}");
}

#[tokio::test]
async fn missing_index_entitlement_releases_the_primary_connection() {
    let (mut cfg, mut requests, _events) = fixture().await;
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg.base_url_ws_public = Some(format!("ws://{}", ws.local_addr().unwrap()));
    cfg.index_symbols = vec!["SPX".into()];
    let registry = SocketReconnectRegistry::default();
    let id = ClientId::from("ALPACA");
    let mut client = registry.scope(|| AlpacaDataClient::new(id, &cfg).unwrap());
    let broker = async {
        let (_, reply) = requests.recv().await.unwrap();
        reply.send((StatusCode::OK, Json(json!([])))).unwrap();
        let primary = accept_stock_socket(&ws).await;
        let mut indices = pending_stock_auth(&ws).await;
        indices
            .send(Message::text(
                r#"[{"T":"error","code":409,"msg":"insufficient subscription"}]"#,
            ))
            .await
            .unwrap();
        (primary, indices)
    };
    let (result, _sockets) = timeout(WAIT, async { tokio::join!(client.connect(), broker) })
        .await
        .unwrap();
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("indices") && error.contains("409"),
        "{error}"
    );
    assert!(client.is_disconnected());
    for name in ["alpaca-sip-data-streams", "alpaca-indices-data-streams"] {
        assert!(registry.handle(id, name.into()).is_none());
    }
}

#[test]
fn only_index_bars_can_omit_volume() {
    let row: StockBar =
        serde_json::from_str(r#"{"o":1,"l":1,"h":1,"c":1,"t":"2026-12-16T13:12:00Z"}"#).unwrap();
    let id = InstrumentId::from("SPY.ALPACA");
    assert!(
        row.bar(live_bar_type(id), STOCK_PRICE_PRECISION, None)
            .is_err()
    );
}

#[tokio::test]
async fn index_only_refresh_skips_equity_discovery() {
    let (mut cfg, mut requests, mut events) = fixture().await;
    cfg.load_symbols = Some(Vec::new());
    cfg.index_symbols = vec!["SPX".into()];
    let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
    let refresh = client.refresh();
    for _ in 0..2 {
        timeout(WAIT, refresh.fetch(client.configured.clone(), false))
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        next_instrument(&mut events).await.id(),
        InstrumentId::from("SPX.ALPACA")
    );
    assert!(events.try_recv().is_err());
    assert!(requests.try_recv().is_err());
}
