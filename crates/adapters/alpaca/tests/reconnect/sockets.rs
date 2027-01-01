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

use nautilus_alpaca::{
    common::enums::{AlpacaOptionFeed, AlpacaOvernightFeed},
    config::AlpacaDataClientConfig,
    data::AlpacaDataClient,
    factories::AlpacaDataClientFactory,
};
use nautilus_common::{
    clients::DataClient,
    live::runner::set_system_event_sender,
    messages::{
        SystemEvent,
        data::{
            SubscribeBars, SubscribeCommand, SubscribeQuotes, SubscriptionError, UnsubscribeQuotes,
        },
        execution::ModifyOrder,
        system::SocketState,
    },
};
use nautilus_live::{
    SocketReconnectRequestOutcome, builder::LiveNodeBuilder, config::LiveNodeConfig,
};
use nautilus_model::{
    data::BarType, identifiers::VenueOrderId, orders::stubs::TestOrderEventStubs,
};
use tokio::time::timeout;

use super::*;

const MARKETS: [(&str, &str); 3] = [
    ("alpaca-sip-data-streams", "/v2/sip"),
    ("alpaca-boats-data-streams", "/v1beta1/boats"),
    ("alpaca-opra-data-streams", "/v1beta1/opra"),
];
const PRIVATE: &str = "alpaca-user-streams";

fn check_modify_during_recovery(
    client: &AlpacaExecutionClient,
    cache: &RefCell<Cache>,
    events: &mut mpsc::UnboundedReceiver<ExecutionEvent>,
) {
    let trader = TraderId::from("TEST-001");
    let account = client.account_id();
    let id = client.client_id();
    let instrument = InstrumentId::from("SPY.ALPACA");
    let venue_id = VenueOrderId::from("WORKING");
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .instrument_id(instrument)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("500"))
        .build();
    order
        .apply(TestOrderEventStubs::submitted(&order, account))
        .unwrap();
    order
        .apply(TestOrderEventStubs::accepted(&order, account, venue_id))
        .unwrap();
    let modify = ModifyOrder::new(
        trader,
        Some(id),
        order.strategy_id(),
        instrument,
        order.client_order_id(),
        Some(venue_id),
        None,
        Some(Price::from("499")),
        None,
        UUID4::new(),
        0.into(),
        None,
        None,
    );
    cache
        .borrow_mut()
        .add_order(order, None, Some(id), false)
        .unwrap();
    client.modify_order(modify).unwrap();
    let ExecutionEvent::Order(OrderEventAny::ModifyDenied(denied)) = events.try_recv().unwrap()
    else {
        panic!("Expected a local modification denial");
    };
    assert!(denied.reason.contains("trade update stream is unavailable"));
}

async fn accept_market(listener: &TcpListener, path: &str) -> WebSocketStream<TcpStream> {
    let mut socket = accept_hdr_async(
        listener.accept().await.unwrap().0,
        |request: &Request, response: Response| {
            assert_eq!(request.uri().path(), path);
            Ok(response)
        },
    )
    .await
    .unwrap();
    let ack = json!([{"T":"success","msg":"authenticated"}]);
    let response = match socket.next().await.unwrap().unwrap() {
        Message::Text(_) => Message::text(ack.to_string()),
        Message::Binary(_) => Message::binary(rmp_serde::to_vec_named(&ack).unwrap()),
        frame => panic!("Expected authentication, received {frame:?}"),
    };
    socket.send(response).await.unwrap();
    socket
}

#[tokio::test]
async fn mixed_quote_batches_keep_valid_members_per_feed() {
    timeout(Duration::from_secs(10), async {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = AlpacaDataClientConfig::builder()
            .api_key("test".into())
            .api_secret("test".into())
            .base_url_http_trading(format!("http://{}", http.local_addr().unwrap()))
            .base_url_ws_public(format!("ws://{}", ws.local_addr().unwrap()))
            .option_feed(AlpacaOptionFeed::Opra)
            .build();
        let app = Router::new().route("/v2/assets", get(async || Json(json!([]))));
        let server = tokio::spawn(axum::serve(http, app).into_future());
        let (tx, _rx) = mpsc::unbounded_channel();
        set_data_event_sender(tx);
        let mut client = AlpacaDataClient::new("ALPACA".into(), &config).unwrap();
        let broker = async {
            let sip = accept_market(&ws, "/v2/sip").await;
            let options = accept_market(&ws, "/v1beta1/opra").await;
            (sip, options)
        };
        let (connected, (mut sip, mut options)) = tokio::join!(client.connect(), broker);
        connected.unwrap();

        let spy = InstrumentId::from("SPY.ALPACA");
        let option = InstrumentId::from("SPY270115C00650000.ALPACA");
        let aapl = InstrumentId::from("AAPL.ALPACA");
        let ids = [spy, "QQQ.XNAS".into(), option, aapl];
        let route = Some(client.client_id());
        let subscribe = SubscribeQuotes::new(ids, route, None, UUID4::new(), 0.into(), None, None);
        let error = client
            .subscribe_quotes(subscribe)
            .unwrap_err()
            .downcast::<SubscriptionError>()
            .unwrap();
        assert_eq!(error.instrument_ids_accepted, [spy, option, aapl]);

        for action in ["subscribe", "unsubscribe"] {
            let frame = sip.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
                json!({"action":action, "quotes":["AAPL","SPY"]})
            );
            let frame = options.next().await.unwrap().unwrap();
            assert_eq!(
                rmp_serde::from_slice::<Value>(&frame.into_data()).unwrap(),
                json!({"action":action, "quotes":[option.symbol]})
            );

            if action == "subscribe" {
                // Release before the subscribe acknowledgements arrive.
                let release =
                    UnsubscribeQuotes::new(ids, route, None, UUID4::new(), 0.into(), None, None);
                let error = client
                    .unsubscribe_quotes(&release)
                    .unwrap_err()
                    .downcast::<SubscriptionError>()
                    .unwrap();
                assert_eq!(error.instrument_ids_accepted, [spy, option, aapl]);

                let ack = json!([{"T":"subscription","quotes":["SPY","AAPL"]}]);
                sip.send(Message::text(ack.to_string())).await.unwrap();
                let ack = json!([{"T":"subscription","quotes":[option.symbol]}]);
                options
                    .send(Message::binary(rmp_serde::to_vec_named(&ack).unwrap()))
                    .await
                    .unwrap();
            }
        }
        client.disconnect().await.unwrap();
        server.abort();
    })
    .await
    .expect("Mixed market subscription timed out");
}

#[tokio::test]
async fn index_aggregation_subscribes_to_native_values() {
    timeout(Duration::from_secs(15), async {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = AlpacaDataClientConfig::builder()
            .index_symbols(vec!["SPX".into()])
            .api_key("test".into())
            .api_secret("test".into())
            .base_url_http_trading(format!("http://{}", http.local_addr().unwrap()))
            .base_url_ws_public(format!("ws://{}", ws.local_addr().unwrap()))
            .build();

        let app = Router::new().route("/v2/assets", get(async || Json(json!([]))));
        let server = tokio::spawn(axum::serve(http, app).into_future());

        let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
            delay_post_stop: Duration::ZERO,
            ..Default::default()
        })
        .unwrap()
        .with_reconciliation(false)
        .add_data_client(None, Box::new(AlpacaDataClientFactory), Box::new(config))
        .unwrap()
        .build()
        .unwrap();
        let broker = async {
            let sip = accept_market(&ws, "/v2/sip").await;
            let index = accept_market(&ws, "/v1beta1/indices").await;
            (sip, index)
        };
        let (started, (_sip, mut socket)) = tokio::join!(node.start(), broker);
        started.unwrap();

        let id = InstrumentId::from("SPX.ALPACA");
        let target = BarType::from("SPX.ALPACA-5-MINUTE-INDEX-INTERNAL");
        let command = SubscribeCommand::Bars(SubscribeBars::new(
            target,
            None,
            Some(*ALPACA_VENUE),
            UUID4::new(),
            0.into(),
            None,
            None,
        ));
        let engine = &node.kernel().data_engine;
        engine
            .borrow_mut()
            .execute_subscribe(command.clone())
            .unwrap();
        assert_eq!(engine.borrow().subscribed_index_prices(), [id]);
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"subscribe","values":["SPX"]})
        );
        socket
            .send(Message::text(
                r#"[{"T":"subscription","values":["SPX"],"bars":[]}]"#,
            ))
            .await
            .unwrap();
        engine
            .borrow_mut()
            .execute_unsubscribe(&command.into_unsubscribe(UUID4::new(), 0.into(), None))
            .unwrap();
        assert!(engine.borrow().subscribed_index_prices().is_empty());
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"unsubscribe","values":["SPX"]})
        );
        node.stop().await.unwrap();
        server.abort();
    })
    .await
    .expect("Index aggregation timed out");
}

#[tokio::test]
async fn internal_bars_keep_their_external_source_across_reconnect() {
    timeout(Duration::from_secs(15), async {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = AlpacaDataClientConfig::builder()
            .api_key("test".into())
            .api_secret("test".into())
            .base_url_http_trading(format!("http://{}", http.local_addr().unwrap()))
            .base_url_ws_public(format!("ws://{}", ws.local_addr().unwrap()))
            .build();

        let assets = json!([{
            "symbol": "AAPL", "class": "us_equity", "exchange": "NASDAQ",
            "status": "active", "tradable": true, "fractionable": true
        }]);

        let app = Router::new().route("/v2/assets", get(async move || Json(assets)));

        let server = tokio::spawn(axum::serve(http, app).into_future());

        let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
            delay_post_stop: Duration::ZERO,
            ..Default::default()
        })
        .unwrap()
        .with_reconciliation(false)
        .add_data_client(None, Box::new(AlpacaDataClientFactory), Box::new(config))
        .unwrap()
        .build()
        .unwrap();
        let (started, mut socket) = tokio::join!(node.start(), accept_market(&ws, "/v2/sip"));
        started.unwrap();

        let target = BarType::from("AAPL.ALPACA-5-MINUTE-LAST-INTERNAL@1-MINUTE-EXTERNAL");
        let source = target.composite();
        let invalid = BarType::from("AAPL.ALPACA-1-MINUTE-LAST-EXTERNAL@30-SECOND-EXTERNAL");

        let subscribe = |bars: &[BarType]| {
            SubscribeCommand::Bars(SubscribeBars::new(
                bars,
                None,
                Some(*ALPACA_VENUE),
                UUID4::new(),
                0.into(),
                None,
                None,
            ))
        };

        let engine = &node.kernel().data_engine;
        let internal = subscribe(&[target]);
        let direct = subscribe(&[source, invalid]);

        {
            let mut engine = engine.borrow_mut();
            engine.execute_subscribe(direct.clone()).unwrap();
            assert_eq!(engine.subscribed_bars(), [source]);
            engine.execute_subscribe(internal.clone()).unwrap();
            engine
                .execute_unsubscribe(&direct.into_unsubscribe(UUID4::new(), 0.into(), None))
                .unwrap();
            assert!(engine.subscribed_bars().contains(&source));
            assert!(engine.subscribed_bars().contains(&target.standard()));
        }

        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"subscribe","bars":["AAPL"]})
        );

        // Lose the acknowledgement and recover only the remaining source
        drop(socket);
        let mut socket = super::equity_status::subscribed_sip(&ws, "bars").await;
        engine
            .borrow_mut()
            .execute_unsubscribe(&internal.into_unsubscribe(UUID4::new(), 0.into(), None))
            .unwrap();
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"action":"unsubscribe","bars":["AAPL"]})
        );
        assert!(engine.borrow().subscribed_bars().is_empty());
        node.stop().await.unwrap();
        server.abort();
    })
    .await
    .expect("Alpaca bar recovery timed out");
}

#[tokio::test]
async fn reconnect_targets_one_socket_across_data_and_execution() {
    timeout(Duration::from_secs(15), exercise_socket_controls())
        .await
        .expect("Alpaca socket recovery timed out");
}

async fn exercise_socket_controls() {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest = format!("http://{}", http.local_addr().unwrap());
    let origin = format!("ws://{}", ws.local_addr().unwrap());
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"1000"})) }),
        )
        .fallback(get(|| async { Json(json!([])) }));

    let server = tokio::spawn(axum::serve(http, app).into_future());
    let data_config = AlpacaDataClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http_trading(rest.clone())
        .base_url_ws_public(origin.clone())
        .overnight_feed(AlpacaOvernightFeed::Boats)
        .option_feed(AlpacaOptionFeed::Opra)
        .build();
    let exec_config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture-key".into())
        .api_secret("fixture-secret".into())
        .base_url_http(rest)
        .base_url_ws_private(format!("{origin}/stream"))
        .build();
    let (data_tx, _data_rx) = mpsc::unbounded_channel();
    let (exec_tx, mut exec_rx) = mpsc::unbounded_channel();
    let (system_tx, mut system_rx) = mpsc::unbounded_channel();
    set_data_event_sender(data_tx);
    set_exec_event_sender(exec_tx);
    set_system_event_sender(system_tx);
    let id = ClientId::from("CUSTOM-ALPACA");
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = ExecutionClientCore::new(
        TraderId::from("TEST-001"),
        id,
        *ALPACA_VENUE,
        OmsType::Netting,
        exec_config.account_id,
        exec_config.account_type,
        None,
        cache.clone(),
    );
    let registry = SocketReconnectRegistry::default();
    let mut data = registry.scope(|| AlpacaDataClient::new(id, &data_config).unwrap());
    let mut exec = registry.scope(|| AlpacaExecutionClient::new(core, &exec_config).unwrap());
    let mut expect_state = async |endpoint: &str, state| {
        let SystemEvent::SocketState(change) = system_rx.recv().await.unwrap();
        assert_eq!(change.client_id, id);
        assert_eq!(change.venue, Some(*ALPACA_VENUE));
        assert_eq!(change.endpoint, endpoint);
        assert_eq!(change.state, state);
    };

    let (connected, mut markets) = tokio::join!(data.connect(), async {
        let mut peers = Vec::new();
        for (endpoint, path) in MARKETS {
            peers.push(accept_market(&ws, path).await);
            expect_state(endpoint, SocketState::Connected).await;
        }
        peers
    });
    connected.unwrap();
    let (connected, _private, _) = tokio::join!(
        exec.connect(),
        accept_private(&ws),
        register_account(&cache, &mut exec_rx),
    );
    connected.unwrap();
    expect_state(PRIVATE, SocketState::Connected).await;

    for ((endpoint, path), peer) in MARKETS.into_iter().zip(&mut markets) {
        let handle = registry.handle(id, endpoint.into()).unwrap();
        assert_eq!(
            handle.request_reconnect(),
            SocketReconnectRequestOutcome::Accepted
        );
        assert_eq!(
            handle.request_reconnect(),
            SocketReconnectRequestOutcome::AlreadyReconnecting
        );
        expect_state(endpoint, SocketState::Disconnected).await;
        assert!(!data.is_connected());
        assert!(exec.is_connected());
        *peer = accept_market(&ws, path).await;
        expect_state(endpoint, SocketState::Connected).await;
        data.connect().await.unwrap();
        assert!(data.is_connected());
    }

    let handle = registry.handle(id, PRIVATE.into()).unwrap();
    assert_eq!(
        handle.request_reconnect(),
        SocketReconnectRequestOutcome::Accepted
    );
    expect_state(PRIVATE, SocketState::Disconnected).await;
    let mut replacement = accept_async(ws.accept().await.unwrap().0).await.unwrap();
    expect_state(PRIVATE, SocketState::Connected).await;
    assert!(data.is_connected());
    assert!(!exec.is_connected());
    check_modify_during_recovery(&exec, &cache, &mut exec_rx);
    acknowledge_private(&mut replacement).await;
    exec.connect().await.unwrap();
    assert!(exec.is_connected());
    assert!(matches!(
        exec_rx.recv().await,
        Some(ExecutionEvent::Account(_))
    ));

    exec.stop().unwrap();
    assert!(registry.handle(id, PRIVATE.into()).is_none());
    let (connected, _restarted) = tokio::join!(exec.connect(), accept_private(&ws));
    connected.unwrap();
    expect_state(PRIVATE, SocketState::Connected).await;
    assert_eq!(
        handle.request_reconnect(),
        SocketReconnectRequestOutcome::Closed
    );
    assert!(registry.handle(id, PRIVATE.into()).is_some());
    drop(exec);
    assert!(registry.handle(id, PRIVATE.into()).is_none());

    data.disconnect().await.unwrap();

    for (endpoint, _) in MARKETS {
        assert!(registry.handle(id, endpoint.into()).is_none());
    }
    assert!(system_rx.try_recv().is_err());
    server.abort();
}
