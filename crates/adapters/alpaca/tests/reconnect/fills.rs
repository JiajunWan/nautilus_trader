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

use std::sync::atomic::AtomicUsize;

use nautilus_model::{identifiers::VenueOrderId, orders::stubs::TestOrderEventStubs};

use super::*;

const VENUE: &str = "VENUE-GAP";
const CLIENT: &str = "GAP-CANCEL";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Evidence {
    Complete,
    Rest,
    WebSocket,
    NewConnection,
    Forbidden,
}

#[rstest]
#[case::complete(Evidence::Complete)]
#[case::rest_delayed(Evidence::Rest)]
#[case::websocket_has_prior_and_missing_fill(Evidence::WebSocket)]
#[case::stale_http_result(Evidence::NewConnection)]
#[case::forbidden(Evidence::Forbidden)]
#[tokio::test]
async fn reconnect_recovers_order_before_releasing_terminal(#[case] evidence: Evidence) {
    tokio::time::timeout(Duration::from_secs(18), exercise_delayed_fills(evidence))
        .await
        .expect("Delayed Alpaca fills did not resolve");
}

async fn exercise_delayed_fills(evidence: Evidence) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .api_key("fixture".into())
        .api_secret("fixture".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();

    let clock = get_atomic_clock_realtime();
    let first = clock.get_time_ns();
    let second = first + DurationNanos::from_millis(1);
    let canceled_at = second + DurationNanos::from_millis(1);
    let mut canceled = order(VENUE, false);
    canceled["client_order_id"] = json!(CLIENT);
    canceled["qty"] = json!("3");
    canceled["status"] = json!("canceled");
    canceled["filled_qty"] = json!("2");
    canceled["filled_avg_price"] = json!("650.00");
    canceled["updated_at"] = json!(canceled_at.to_rfc3339());
    let history_order = canceled.clone();
    let row = |id, cum_qty, ts: UnixNanos| {
        json!({
            "id": id, "order_id": VENUE, "symbol": "SPY", "side": "buy",
            "qty": "1", "cum_qty": cum_qty, "price": "650.00", "transaction_time":ts.to_rfc3339()
        })
    };
    let first_fill = row("activity-1", "1", first);
    let second_fill = row("activity-2", "2", second);
    let missing = json!([first_fill]);
    let full = json!([first_fill, second_fill, second_fill]);
    let initial = if evidence == Evidence::Complete {
        full.clone()
    } else {
        missing
    };
    let (targets, mut targeted) = mpsc::unbounded_channel();
    let reads = Arc::new(AtomicUsize::new(0));
    let fill_reads = Arc::clone(&reads);
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000","account_number":"001"})) }),
        )
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let rows = if q["status"] == "open" {
                    json!([])
                } else {
                    json!([history_order])
                };
                async move { Json(rows) }
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let initial = initial.clone();
                let targets = targets.clone();
                let fill_reads = Arc::clone(&fill_reads);
                async move {
                    if let Some(target) = q.get("order_id") {
                        assert_eq!(target, VENUE);
                        assert!(!q.contains_key("after"));
                        let (reply, wait) = oneshot::channel();
                        targets.send(reply).unwrap();
                        wait.await.unwrap()
                    } else {
                        assert!(q.contains_key("after"));
                        fill_reads.fetch_add(1, Ordering::SeqCst);
                        Ok(Json(initial))
                    }
                }
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());

    let (events_tx, mut events) = mpsc::unbounded_channel();
    set_exec_event_sender(events_tx);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let client_id = ClientId::from("ALPACA");
    let core = ExecutionClientCore::new(
        TraderId::from("TEST-001"),
        client_id,
        *ALPACA_VENUE,
        OmsType::Netting,
        config.account_id,
        AccountType::Margin,
        None,
        cache.clone(),
    );
    let mut client = AlpacaExecutionClient::new(core, &config).unwrap();
    let mut cached = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(InstrumentId::from("SPY.ALPACA"))
        .client_order_id(ClientOrderId::from(CLIENT))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(3))
        .build();
    cached
        .apply(TestOrderEventStubs::submitted(&cached, config.account_id))
        .unwrap();
    cached
        .apply(TestOrderEventStubs::accepted(
            &cached,
            config.account_id,
            VenueOrderId::from(VENUE),
        ))
        .unwrap();
    cache
        .borrow_mut()
        .add_order(cached, None, Some(client_id), false)
        .unwrap();
    let (connected, mut original, _) = tokio::join!(
        client.connect(),
        accept_private(&ws),
        register_account(&cache, &mut events),
    );
    connected.unwrap();
    let live_fill = |count, ts: UnixNanos| {
        let mut row = canceled.clone();
        row["status"] = json!("partially_filled");
        row["filled_qty"] = json!(count);
        row["updated_at"] = json!(ts.to_rfc3339());
        json!({"stream":"trade_updates","data":{
            "event":"partial_fill","order":row,"qty":"1","price":"650.00","timestamp":ts.to_rfc3339()
        }})
        .to_string()
    };
    if evidence == Evidence::WebSocket {
        original
            .send(Message::text(live_fill("1", first)))
            .await
            .unwrap();
        assert!(matches!(
            events.recv().await.unwrap(),
            ExecutionEvent::Order(OrderEventAny::Filled(_))
        ));
    }
    drop(original);
    let mut replacement = accept_private(&ws).await;
    if evidence != Evidence::Complete {
        if evidence != Evidence::WebSocket {
            let ExecutionEvent::Report(ExecutionReport::Fill(first)) = events.recv().await.unwrap()
            else {
                panic!("Expected the available fill before terminal recovery")
            };
            assert_eq!(first.venue_order_id.as_str(), VENUE);
            assert_eq!(first.last_qty, Quantity::from(1));
        }
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Account(_))
        ));
        assert!(!client.is_connected());
    }
    match evidence {
        Evidence::Complete => {}
        Evidence::Rest => {
            targeted
                .recv()
                .await
                .unwrap()
                .send(Err(StatusCode::SERVICE_UNAVAILABLE))
                .unwrap();
            targeted.recv().await.unwrap().send(Ok(Json(full))).unwrap();
        }
        Evidence::WebSocket => {
            let canceled = json!({"stream":"trade_updates","data":{
                "event":"canceled","order":canceled,"timestamp":canceled_at.to_rfc3339()
            }});
            replacement
                .send(Message::text(canceled.to_string()))
                .await
                .unwrap();
            replacement
                .send(Message::text(live_fill("2", second)))
                .await
                .unwrap();
        }
        Evidence::NewConnection => {
            let old = targeted.recv().await.unwrap();
            drop(replacement);
            replacement = accept_async(ws.accept().await.unwrap().0).await.unwrap();
            old.send(Ok(Json(full.clone()))).unwrap();
            acknowledge_private(&mut replacement).await;
            assert!(matches!(
                events.recv().await,
                Some(ExecutionEvent::Account(_))
            ));
            assert!(!client.is_connected());
            targeted.recv().await.unwrap().send(Ok(Json(full))).unwrap();
        }
        Evidence::Forbidden => {
            targeted
                .recv()
                .await
                .unwrap()
                .send(Err(StatusCode::FORBIDDEN))
                .unwrap();
            let result = tokio::time::timeout(Duration::from_secs(4), replacement.next()).await;
            assert!(
                result.is_ok(),
                "Expected the failed recovery to close the session"
            );
            assert!(!client.is_connected());
            assert!(events.try_recv().is_err());
            assert!(targeted.try_recv().is_err());
            let order = OrderTestBuilder::new(OrderType::Market)
                .instrument_id(InstrumentId::from("SPY.ALPACA"))
                .client_order_id(ClientOrderId::from("AFTER-FAILURE"))
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(1))
                .build();
            let submit = SubmitOrder::from_order(
                &order,
                TraderId::from("TEST-001"),
                Some(client_id),
                None,
                UUID4::new(),
                0.into(),
            );
            cache
                .borrow_mut()
                .add_order(order, None, Some(client_id), false)
                .unwrap();
            client.submit_order(submit).unwrap();
            assert!(matches!(
                events.recv().await.unwrap(), ExecutionEvent::Order(OrderEventAny::Denied(denied))
                if denied.reason.as_str().contains("HTTP 403") && denied.reason.as_str().contains(VENUE)
            ));
            client.disconnect().await.unwrap();
            server.abort();
            return;
        }
    }

    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
        events.recv().await.unwrap()
    else {
        panic!("Expected terminal report once the real fills cover it")
    };
    assert_eq!(report.venue_order_id.as_str(), VENUE);
    assert_eq!(report.order_status, OrderStatus::Canceled);
    assert_eq!(report.filled_qty, Quantity::from(2));
    assert_eq!(
        fills.len(),
        if evidence == Evidence::Complete { 2 } else { 1 }
    );
    assert_eq!(fills.last().unwrap().ts_event, second);
    if evidence == Evidence::Complete {
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Account(_))
        ));
    }
    while !client.is_connected() {
        tokio::task::yield_now().await;
    }
    replacement
        .send(Message::text(live_fill("2", second)))
        .await
        .unwrap();
    stream_update(&mut replacement, "BARRIER", false).await;
    assert!(matches!(
        events.recv().await.unwrap(),
        ExecutionEvent::Report(ExecutionReport::Order(report)) if report.venue_order_id.as_str() == "BARRIER"
    ));
    assert!(targeted.try_recv().is_err());
    assert_eq!(
        reads.load(Ordering::SeqCst),
        if evidence == Evidence::NewConnection {
            2
        } else {
            1
        }
    );
    client.disconnect().await.unwrap();
    server.abort();
}
