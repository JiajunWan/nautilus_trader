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

//! Exercises SIP volatility pauses and order submission through a running Rust strategy.

use std::time::Duration;

use axum::{Json, Router, routing::get};
use futures_util::{SinkExt, StreamExt};
use nautilus_alpaca::{
    config::{AlpacaDataClientConfig, AlpacaExecutionClientConfig},
    factories::{AlpacaDataClientFactory, AlpacaExecutionClientFactory},
};
use nautilus_common::actor::DataActor;
use nautilus_live::{builder::LiveNodeBuilder, config::LiveNodeConfig};
use nautilus_model::{
    data::InstrumentStatus,
    enums::{MarketStatusAction, OrderSide, OrderStatus, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId},
    orders::Order,
    types::{Price, Quantity},
};
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

use super::accept_private;

#[derive(Debug)]
struct ResumeStrategy {
    core: StrategyCore,
    instrument_id: InstrumentId,
    paused: bool,
    callbacks: mpsc::UnboundedSender<InstrumentStatus>,
}

nautilus_strategy!(ResumeStrategy);

impl DataActor for ResumeStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_instrument_status(self.instrument_id, None, None);
        Ok(())
    }

    fn on_instrument_status(&mut self, status: &InstrumentStatus) -> anyhow::Result<()> {
        match status.action {
            MarketStatusAction::Pause => self.paused = true,
            MarketStatusAction::Halt => self.paused = false,
            MarketStatusAction::Trading if std::mem::take(&mut self.paused) => {
                let order = self.order().limit(
                    status.instrument_id,
                    OrderSide::Buy,
                    Quantity::from(1),
                    Price::from("100.00"),
                    Some(TimeInForce::Day),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)?;
            }
            _ => {}
        }
        self.callbacks.send(*status)?;
        Ok(())
    }
}

#[expect(
    clippy::result_large_err,
    reason = "tungstenite fixes the handshake callback error type"
)]
pub(super) async fn subscribed_sip(
    listener: &TcpListener,
    channel: &str,
) -> WebSocketStream<TcpStream> {
    let mut socket = accept_hdr_async(
        listener.accept().await.unwrap().0,
        |req: &Request, resp: Response| {
            assert_eq!(req.uri().path(), "/v2/sip");
            Ok(resp)
        },
    )
    .await
    .unwrap();
    for (expected, reply) in [
        (
            json!({"action":"auth","key":"test","secret":"test"}),
            json!([{"T":"success","msg":"authenticated"}]),
        ),
        (
            json!({"action":"subscribe",(channel):["AAPL"]}),
            json!([{"T":"subscription",(channel):["AAPL"]}]),
        ),
    ] {
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            expected
        );
        socket.send(Message::text(reply.to_string())).await.unwrap();
    }
    socket
}

#[tokio::test]
async fn rust_strategy_submits_once_per_sip_volatility_resumption() {
    use MarketStatusAction::{Halt, Pause, Quoting, Trading};

    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let private = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", http.local_addr().unwrap());
    let data = AlpacaDataClientConfig::builder()
        .api_key("test".into())
        .api_secret("test".into())
        .base_url_http(origin.clone())
        .base_url_http_trading(origin.clone())
        .base_url_ws_public(format!("ws://{}", market.local_addr().unwrap()))
        .update_instruments_interval_mins(0)
        .build();
    let execution = AlpacaExecutionClientConfig::builder()
        .api_key("test".into())
        .api_secret("test".into())
        .base_url_http(origin)
        .base_url_ws_private(format!("ws://{}", private.local_addr().unwrap()))
        .build();
    let (record, mut posts) = mpsc::unbounded_channel();
    let empty = || async { Json(json!([])) };
    let app = Router::new()
        .route("/v2/assets", get(|| async {
            Json(json!([{"symbol":"AAPL","class":"us_equity","exchange":"NASDAQ","status":"active","tradable":true,"fractionable":true}]))
        }))
        .route("/v2/account", get(|| async {
            Json(json!({"account_number":"TEST","currency":"USD","cash":"10000"}))
        }))
        .route("/v2/positions", get(empty))
        .route("/v2/account/activities", get(empty))
        .route("/v2/orders", get(empty).post(async move |Json(mut row): Json<Value>| {
            row["id"] = json!(uuid::Uuid::new_v4().to_string());
            row["status"] = json!("new");
            row["asset_class"] = json!("us_equity");
            row["filled_qty"] = json!("0");
            row["created_at"] = json!(nautilus_core::time::get_atomic_clock_realtime().get_time_ns().to_rfc3339());
            record.send(row.clone()).unwrap();
            Json(row)
        }));
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })
    .unwrap()
    .with_reconciliation(false)
    .add_data_client(None, Box::new(AlpacaDataClientFactory), Box::new(data))
    .unwrap()
    .add_exec_client(
        None,
        Box::new(AlpacaExecutionClientFactory),
        Box::new(execution),
    )
    .unwrap()
    .build()
    .unwrap();
    let instrument_id = InstrumentId::from("AAPL.ALPACA");
    let (callbacks, mut observed) = mpsc::unbounded_channel();
    node.add_strategy(ResumeStrategy {
        core: StrategyCore::new(StrategyConfig::default()),
        instrument_id,
        paused: false,
        callbacks,
    })
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache();
    let broker = async {
        let (mut sip, mut private_socket) = tokio::join!(
            subscribed_sip(&market, "statuses"),
            accept_private(&private)
        );
        let mut posted_ids = Vec::new();
        for (round, start_minute) in [5, 20].into_iter().enumerate() {
            if round == 1 {
                drop(sip);
                sip = subscribed_sip(&market, "statuses").await;
            }
            for (code, reason, minute, action, expected_posts) in [
                ("H", "T1", start_minute - 2, Halt, round),
                ("T", "", start_minute - 1, Trading, round),
                ("P", "LUDP", start_minute, Pause, round),
                ("Q", "T7", start_minute + 4, Quoting, round),
                ("T", "", start_minute + 5, Trading, round + 1),
                ("T", "", start_minute + 5, Trading, round + 1),
            ] {
                let row = json!([{"T":"s","S":"AAPL","sc":code,"rc":reason,"z":"C",
                    "t":format!("2026-11-23T15:{minute:02}:00Z")}]);
                sip.send(Message::text(row.to_string())).await.unwrap();
                let event = observed.recv().await.unwrap();
                assert_eq!(event.instrument_id, instrument_id);
                assert_eq!(event.action, action);
                assert_eq!(event.is_trading, Some(action == Trading));
                if action == Quoting {
                    assert_eq!(event.is_quoting, Some(true));
                }
                let order_count = cache
                    .borrow()
                    .orders(None, Some(&instrument_id), None, None, None)
                    .len();
                assert_eq!(order_count, expected_posts, "round {round}, status {code}");
                if posted_ids.len() < expected_posts {
                    let order = posts.recv().await.unwrap();
                    assert_eq!(order["symbol"], "AAPL");
                    assert_eq!(order["type"], "limit");
                    assert_eq!(order["side"], "buy");
                    assert_eq!(order["qty"], "1");
                    assert_eq!(order["time_in_force"], "day");
                    let id = ClientOrderId::from(order["client_order_id"].as_str().unwrap());
                    let update = json!({"stream":"trade_updates","data":{
                        "event":"new","timestamp":order["created_at"],"order":order
                    }});
                    private_socket
                        .send(Message::text(update.to_string()))
                        .await
                        .unwrap();
                    while !cache
                        .borrow()
                        .order(&id)
                        .is_some_and(|o| o.status() == OrderStatus::Accepted)
                    {
                        tokio::task::yield_now().await;
                    }
                    assert!(!posted_ids.contains(&id));
                    posted_ids.push(id);
                }
            }
        }
        assert_eq!(posted_ids.len(), 2);
        handle.stop();
        (sip, private_socket)
    };
    let (result, _sockets) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(node.run(), broker)
    })
    .await
    .expect("Timed out waiting for SIP callbacks or broker orders");
    result.unwrap();
    assert!(posts.try_recv().is_err());
    node.dispose();
    server.abort();
}
