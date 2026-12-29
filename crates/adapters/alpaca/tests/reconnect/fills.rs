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

use nautilus_common::{
    live::runner::replace_exec_event_sender,
    msgbus::{self, TypedHandler},
};
use nautilus_live::{runner::AsyncRunner, testing::ExecutionHarness};
use nautilus_model::{
    identifiers::VenueOrderId, instruments::stubs::equity_aapl, orders::stubs::TestOrderEventStubs,
};

use super::{startup::accept_order, *};

const VENUE: &str = "VENUE-GAP";
const CLIENT: &str = "GAP-CANCEL";

fn market_entry(local: &str, qty: i64, bracket: bool) -> OrderAny {
    let mut builder = OrderTestBuilder::new(OrderType::Market);
    if bracket {
        builder
            .order_list_id("BRACKET".into())
            .contingency_type(ContingencyType::Oto)
            .linked_order_ids(vec!["PROFIT".into(), "STOP".into()]);
    }
    builder
        .instrument_id(InstrumentId::from("SPY.ALPACA"))
        .client_order_id(ClientOrderId::from(local))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(qty))
        .build()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Evidence {
    Complete,
    Unbound,
    Rest,
    WebSocket,
    NewConnection,
    Forbidden,
}

#[tokio::test]
async fn reconnect_recovers_the_first_execution_before_order_acknowledgment() {
    tokio::time::timeout(
        Duration::from_secs(12),
        exercise_delayed_fills(Evidence::Unbound, false),
    )
    .await
    .unwrap();
}

#[rstest]
#[case::complete(Evidence::Complete)]
#[case::rest_delayed(Evidence::Rest)]
#[case::websocket_has_prior_and_missing_fill(Evidence::WebSocket)]
#[case::stale_http_result(Evidence::NewConnection)]
#[case::forbidden(Evidence::Forbidden)]
#[tokio::test]
async fn reconnect_recovers_order_before_releasing_terminal(
    #[case] evidence: Evidence,
    #[values(false, true)] bracket: bool,
) {
    tokio::time::timeout(
        Duration::from_secs(18),
        exercise_delayed_fills(evidence, bracket),
    )
    .await
    .expect("Delayed Alpaca fills did not resolve");
}

async fn exercise_delayed_fills(evidence: Evidence, bracket: bool) {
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
    if bracket {
        canceled["order_class"] = json!("bracket");
    }
    canceled["client_order_id"] = json!(CLIENT);
    canceled["qty"] = json!("3");
    canceled["status"] = json!("canceled");
    canceled["filled_qty"] = json!("2");
    canceled["filled_avg_price"] = json!("650.00");
    canceled["updated_at"] = json!(canceled_at.to_rfc3339());
    let history_order = canceled.clone();
    let detail = canceled.clone();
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
    let (snapshots, mut snapshots_started) = mpsc::unbounded_channel();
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
                } else if evidence == Evidence::Rest {
                    json!([history_order, order("SNAPSHOT-RACE", false)])
                } else {
                    json!([history_order])
                };
                async move { Json(rows) }
            }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders:by_client_order_id",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                assert_eq!(q["client_order_id"], CLIENT);
                Json(detail)
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let initial = initial.clone();
                let targets = targets.clone();
                let snapshots = snapshots.clone();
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
                        if evidence == Evidence::Rest {
                            let (reply, wait) = oneshot::channel();
                            snapshots.send(reply).unwrap();
                            wait.await.unwrap();
                        }
                        Ok(Json(initial))
                    }
                }
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());

    let client_id = ClientId::from("ALPACA");
    let mut instrument = equity_aapl();
    instrument.id = "SPY.ALPACA".into();
    instrument.raw_symbol = "SPY".into();
    let harness = ExecutionHarness::new(
        TraderId::from("TEST-001"),
        client_id,
        config.account_id,
        instrument.into(),
    );
    let cache = harness.cache();
    let (events_tx, mut events) = mpsc::unbounded_channel();
    replace_exec_event_sender(events_tx);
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
    let cache_order = |local: &str, venue: &str, qty: i64| {
        let mut cached = market_entry(local, qty, bracket && local == CLIENT);
        cached
            .apply(TestOrderEventStubs::submitted(&cached, config.account_id))
            .unwrap();

        if evidence != Evidence::Unbound {
            cached
                .apply(TestOrderEventStubs::accepted(
                    &cached,
                    config.account_id,
                    VenueOrderId::from(venue),
                ))
                .unwrap();
        }
        cache
            .borrow_mut()
            .add_order(cached, None, Some(client_id), false)
            .unwrap();
    };
    cache_order(CLIENT, VENUE, 3);
    if evidence == Evidence::Rest {
        cache_order("INDEPENDENT", "INDEPENDENT", 1);
        cache_order("SNAPSHOT-RACE", "SNAPSHOT-RACE", 1);
    }
    let (connected, mut original, _) = tokio::join!(
        client.connect(),
        accept_private(&ws),
        register_account(cache, &mut events),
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

    if evidence == Evidence::Unbound {
        assert!(matches!(events.recv().await.unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(e))
                if e.venue_order_id.as_str() == VENUE && e.client_order_id.as_str() == CLIENT));
    }

    if evidence == Evidence::Rest {
        let release = snapshots_started.recv().await.unwrap();
        stream_update(&mut replacement, "SNAPSHOT-RACE", true).await;
        assert!(matches!(events.recv().await.unwrap(),
            ExecutionEvent::Order(OrderEventAny::Filled(fill))
            if fill.client_order_id.as_str() == "SNAPSHOT-RACE"));
        assert!(!client.is_connected());
        // The older working row from this snapshot must not follow the live fill.
        release.send(()).unwrap();
    }
    if evidence != Evidence::Complete {
        if evidence != Evidence::WebSocket {
            let ExecutionEvent::Report(ExecutionReport::Fill(first)) = events.recv().await.unwrap()
            else {
                panic!("Expected the available fill before terminal recovery")
            };
            assert_eq!(first.venue_order_id.as_str(), VENUE);
            assert_eq!(first.client_order_id, Some(CLIENT.into()));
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
        Evidence::Unbound => {
            targeted.recv().await.unwrap().send(Ok(Json(full))).unwrap();
        }
        Evidence::Rest => {
            let held = targeted.recv().await.unwrap();
            let (observed, mut strategy) = mpsc::unbounded_channel();
            let handler = TypedHandler::from(move |event: &OrderEventAny| {
                if let OrderEventAny::Filled(fill) = event
                    && fill.client_order_id.as_str() == "INDEPENDENT"
                {
                    observed.send(fill.last_qty).unwrap();
                }
            });
            msgbus::subscribe_order_events("events.order.*".into(), handler.clone(), None);
            stream_update(&mut replacement, "INDEPENDENT", true).await;
            let ExecutionEvent::Order(event) = events.recv().await.unwrap() else {
                panic!("Expected independent order fill");
            };
            harness.exec_engine().borrow_mut().process(&event);
            assert_eq!(strategy.recv().await.unwrap(), Quantity::from(1));
            msgbus::unsubscribe_order_events("events.order.*".into(), &handler);
            assert!(!client.is_connected());
            held.send(Err(StatusCode::SERVICE_UNAVAILABLE)).unwrap();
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplacementHistory {
    Single,
    Multiple,
    SuccessorOnly,
}

#[rstest]
#[case::single(ReplacementHistory::Single)]
#[case::multiple(ReplacementHistory::Multiple)]
#[case::from_successor(ReplacementHistory::SuccessorOnly)]
#[tokio::test]
async fn recovers_real_fills_for_both_replacement_uuids(
    #[case] scenario: ReplacementHistory,
    #[values(false, true)] query: bool,
    #[values(false, true)] bracket: bool,
) {
    tokio::time::timeout(
        Duration::from_secs(12),
        exercise_replacement_fills(scenario, query, bracket),
    )
    .await
    .expect("Alpaca replacement fills did not resolve");
}

async fn exercise_replacement_fills(scenario: ReplacementHistory, query: bool, bracket: bool) {
    const OLD: &str = "A-PREDECESSOR";
    const MIDDLE: &str = "INTERMEDIATE";
    const NEW: &str = "B-SUCCESSOR";
    const LOCAL: &str = "REPLACE-FILLS";
    let first = get_atomic_clock_realtime().get_time_ns();
    let second = first + DurationNanos::from_millis(1);
    let settled = second + DurationNanos::from_millis(1);
    let mut old = order(OLD, false);

    if scenario != ReplacementHistory::SuccessorOnly {
        old["client_order_id"] = json!(LOCAL);
    }
    old["status"] = json!("replaced");
    old["replaced_by"] = json!(NEW);
    old["qty"] = json!("12");
    old["filled_qty"] = json!("3");
    old["created_at"] = json!(first.to_rfc3339());
    old["updated_at"] = json!(first.to_rfc3339());
    let mut new = order(NEW, false);

    if bracket {
        old["order_class"] = json!("bracket");
        new["order_class"] = json!("bracket");
    }
    new["replaces"] = json!(OLD);
    new["status"] = json!("canceled");
    new["qty"] = json!("12");
    new["filled_qty"] = json!("10");
    new["created_at"] = json!(second.to_rfc3339());
    new["updated_at"] = json!(settled.to_rfc3339());
    let activity = |id, qty, cum_qty, price, ts: UnixNanos| {
        json!({"id":id,"order_id":id,"symbol":"SPY","side":"buy","qty":qty,
            "cum_qty":cum_qty,"price":price,"transaction_time": ts.to_rfc3339()})
    };
    let old_fill = activity(OLD, "3", "3", "650", first);
    let new_fill = activity(NEW, "7", "10", "651", second);
    let (request_tx, mut requests) = mpsc::unbounded_channel();
    let old_reads = Arc::new(AtomicUsize::new(0));
    let mut history = Vec::new();

    if scenario == ReplacementHistory::Multiple {
        let mut middle = old.clone();
        middle["id"] = json!(MIDDLE);
        middle["client_order_id"] = json!(MIDDLE);
        middle["replaces"] = json!(OLD);
        middle["replaced_by"] = json!(NEW);
        old["replaced_by"] = json!(MIDDLE);
        new["replaces"] = json!(MIDDLE);
        history.push(middle);
    }
    history.extend([old.clone(), new.clone()]);
    let exact = history.clone();
    let (initial, updates): (_, &[_]) = match scenario {
        ReplacementHistory::Single => (OLD, &[NEW]),
        ReplacementHistory::Multiple => (OLD, &[MIDDLE, NEW]),
        ReplacementHistory::SuccessorOnly => {
            // A nested group lookup can first identify a member by its current UUID
            history = vec![new.clone()];
            (NEW, &[])
        }
    };
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000","account_number":"001"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let rows = if q["status"] == "open" {
                    Vec::new()
                } else {
                    history.clone()
                };
                async move { Json(rows) }
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(move |Path(id): Path<String>| {
                let row = exact.iter().find(|row| row["id"] == id).cloned().unwrap();
                async move { Json(row) }
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let result = match q.get("order_id").map(String::as_str) {
                    None => Ok(Json(vec![new_fill.clone(), new_fill.clone()])),
                    Some(venue) => {
                        assert!(!q.contains_key("after"));
                        request_tx.send(venue.to_owned()).unwrap();
                        match venue {
                            OLD if query && old_reads.fetch_add(1, Ordering::SeqCst) == 0 => {
                                Err(StatusCode::SERVICE_UNAVAILABLE)
                            }
                            OLD => Ok(Json(vec![old_fill.clone(), old_fill.clone()])),
                            NEW => Ok(Json(vec![new_fill.clone(), new_fill.clone()])),
                            _ => panic!("Unexpected fill query for {venue}"),
                        }
                    }
                };
                async move { result }
            }),
        );
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let account = AccountId::from("ALPACA-001");
    let mut instrument = equity_aapl();
    instrument.id = "SPY.ALPACA".into();
    let harness = ExecutionHarness::new(trader, client_id, account, instrument.into());
    let cache = harness.cache();
    let local = ClientOrderId::from(LOCAL);
    let cached = accept_order(market_entry(LOCAL, 12, bracket), account, initial);
    let strategy = cached.strategy_id();
    cache
        .borrow_mut()
        .add_order(cached, None, Some(client_id), false)
        .unwrap();
    let (mut client, original, mut events, server) =
        connect_with_listener(app, cache.clone(), CancellationToken::new(), &ws).await;
    let query_order = || {
        QueryOrder::new(
            trader,
            Some(client_id),
            strategy,
            harness.instrument_id(),
            local,
            Some(initial.into()),
            UUID4::new(),
            0.into(),
            None,
            None,
        )
    };
    let mut socket = if query {
        client.query_order(query_order()).unwrap();
        original
    } else {
        drop(original);
        accept_private(&ws).await
    };

    for &id in updates {
        let event = events.recv().await.unwrap();
        let ExecutionEvent::Order(OrderEventAny::Updated(update)) = &event else {
            panic!("Expected the replacement binding before its fills");
        };
        assert_eq!(update.venue_order_id, Some(id.into()));
        assert_eq!(update.client_order_id, local);
        AsyncRunner::handle_exec_event(event);
    }
    let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = events.recv().await.unwrap() else {
        panic!("Expected the available successor fill before the terminal report");
    };
    assert_eq!(fill.venue_order_id, NEW.into());
    assert_eq!(fill.client_order_id, Some(local));
    assert_eq!(fill.last_qty, Quantity::from(7));
    assert_eq!(fill.last_px, Price::from("651"));
    let successor_trade = fill.trade_id;
    AsyncRunner::handle_exec_report(ExecutionReport::Fill(fill));

    if query {
        assert_eq!(requests.recv().await.as_deref(), Some(OLD));
        assert_eq!(requests.recv().await.as_deref(), Some(NEW));
        client.query_order(query_order()).unwrap();
    } else {
        assert!(matches!(
            events.recv().await,
            Some(ExecutionEvent::Account(_))
        ));
    }
    assert_eq!(requests.recv().await.as_deref(), Some(OLD));
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
        events.recv().await.unwrap()
    else {
        panic!("Expected the predecessor fill and confirmed terminal report");
    };
    assert_eq!(report.venue_order_id, NEW.into());
    assert_eq!(report.client_order_id, Some(local));
    assert_eq!(report.order_status, OrderStatus::Canceled);
    assert_eq!(report.filled_qty, Quantity::from(10));
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].venue_order_id, OLD.into());
    assert_eq!(fills[0].client_order_id, Some(local));
    assert_eq!(fills[0].last_qty, Quantity::from(3));
    assert_eq!(fills[0].last_px, Price::from("650"));
    let predecessor_trade = fills[0].trade_id;
    AsyncRunner::handle_exec_report(ExecutionReport::OrderWithFills(report, fills));
    {
        let cache = cache.borrow();
        let cached = cache.order_ref(&local).unwrap();
        assert_eq!(cached.filled_qty(), Quantity::from(10));
        assert_eq!(cached.venue_order_id(), Some(NEW.into()));
        assert_eq!(cached.trade_ids(), [&successor_trade, &predecessor_trade]);
        assert_eq!(cached.status(), OrderStatus::Canceled);
    }

    for (mut row, qty, px, ts) in [(old, "3", "650", first), (new, "7", "651", second)] {
        row["status"] = json!("partially_filled");
        socket.send(Message::text(json!({"stream":"trade_updates","data":{
            "event":"partial_fill","order":row,"qty":qty,"price":px,"timestamp":ts.to_rfc3339()
        }}).to_string())).await.unwrap();
    }
    stream_update(&mut socket, "REPLACE-BARRIER", false).await;
    assert!(
        matches!(events.recv().await.unwrap(), ExecutionEvent::Report(ExecutionReport::Order(report))
        if report.venue_order_id.as_str() == "REPLACE-BARRIER")
    );
    assert!(requests.try_recv().is_err());
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[case::zero_cancel("canceled", "zero")]
#[case::zero_expiry("expired", "zero")]
#[case::cancel_then_rest("canceled", "rest")]
#[case::expiry_then_stream("expired", "stream")]
#[case::short_final_fill("fill", "rest")]
#[case::late_fill_after_timeout("canceled", "timeout")]
#[tokio::test]
async fn live_terminal_waits_for_real_executions(
    #[case] event: &str,
    #[case] source: &str,
    #[values(OrderStatus::Submitted, OrderStatus::Accepted)] initial: OrderStatus,
) {
    tokio::time::timeout(
        Duration::from_secs(45),
        live_terminal(event, source, initial, None),
    )
    .await
    .expect("live fill recovery stalled");
}

#[rstest]
#[case::zero_cancel("bracket", "canceled", "zero", OrderStatus::Accepted)]
#[case::cancel_then_rest("bracket", "canceled", "rest", OrderStatus::Accepted)]
#[case::expiry_then_stream("oto", "expired", "stream", OrderStatus::Accepted)]
#[case::short_final_fill("oco", "fill", "rest", OrderStatus::Accepted)]
#[case::first_notice_is_fill("oco", "fill", "rest", OrderStatus::Submitted)]
#[case::late_fill_after_timeout("oco", "canceled", "timeout", OrderStatus::Accepted)]
#[tokio::test]
async fn bound_exit_waits_for_real_executions(
    #[case] class: &str,
    #[case] event: &str,
    #[case] source: &str,
    #[case] initial: OrderStatus,
) {
    tokio::time::timeout(
        Duration::from_secs(45),
        live_terminal(event, source, initial, Some(class)),
    )
    .await
    .expect("Bound exit fill recovery stalled");
}

async fn live_terminal(event: &str, source: &str, initial: OrderStatus, group: Option<&str>) {
    use nautilus_model::events::OrderEventType;

    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = AlpacaExecutionClientConfig::builder()
        .http_timeout_secs(60)
        .api_key("fixture".into())
        .api_secret("fixture".into())
        .base_url_http(format!("http://{}", http.local_addr().unwrap()))
        .base_url_ws_private(format!("ws://{}", ws.local_addr().unwrap()))
        .build();
    let (requests, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000","account_number":"001"})) }),
        )
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/account/activities/FILL",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let requests = requests.clone();
                async move {
                    assert_eq!(q["order_id"], VENUE);
                    let (tx, rx) = oneshot::channel::<Value>();
                    requests.send(tx).unwrap();
                    Json(rx.await.unwrap_or_else(|_| json!([])))
                }
            }),
        );
    let server = tokio::spawn(axum::serve(http, app).into_future());
    let mut instrument = equity_aapl();
    instrument.id = "SPY.ALPACA".into();
    instrument.raw_symbol = "SPY".into();
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let harness = ExecutionHarness::new(trader, client_id, config.account_id, instrument.into());
    let cache = harness.cache();
    let (tx, mut events) = mpsc::unbounded_channel();
    replace_exec_event_sender(tx);
    let core = ExecutionClientCore::new(
        trader,
        client_id,
        *ALPACA_VENUE,
        OmsType::Netting,
        config.account_id,
        AccountType::Margin,
        None,
        cache.clone(),
    );
    let mut client = AlpacaExecutionClient::new(core, &config).unwrap();
    let local = ClientOrderId::from(CLIENT);
    let mut builder = OrderTestBuilder::new(OrderType::Market);
    if let Some(class) = group {
        builder
            .kind(OrderType::Limit)
            .price(Price::from("502"))
            .order_list_id("GROUP".into());
        if class != "oco" {
            builder.parent_order_id("ENTRY".into());
        }

        if class != "oto" {
            builder
                .contingency_type(ContingencyType::Oco)
                .linked_order_ids(vec!["STOP".into()]);
        }
    }
    let mut cached = builder
        .trader_id(trader)
        .instrument_id("SPY.ALPACA".into())
        .client_order_id(local)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(4))
        .build();
    cached
        .apply(TestOrderEventStubs::submitted(&cached, config.account_id))
        .unwrap();
    if initial == OrderStatus::Accepted {
        cached
            .apply(TestOrderEventStubs::accepted(
                &cached,
                config.account_id,
                VENUE.into(),
            ))
            .unwrap();
    }
    cache
        .borrow_mut()
        .add_order(cached, None, Some(client_id), false)
        .unwrap();
    let (connected, mut socket, _) = tokio::join!(
        client.connect(),
        accept_private(&ws),
        register_account(cache, &mut events)
    );
    connected.unwrap();

    let first = get_atomic_clock_realtime().get_time_ns();
    let last = first + DurationNanos::from_millis(1);
    let frame = |event, status, cumulative, qty, px, time: UnixNanos| {
        let mut row = order(VENUE, false);
        row["client_order_id"] = json!(CLIENT);

        if let Some(class) = group {
            if initial == OrderStatus::Accepted {
                row["client_order_id"] = json!("BROKER-EXIT");
            }
            row["order_class"] = json!(class);
            row["type"] = json!("limit");
            row["limit_price"] = json!("502");
        }
        row["qty"] = json!("4");
        row["status"] = json!(status);
        row["filled_qty"] = json!(cumulative);
        row["submitted_at"] = json!(first.to_rfc3339());
        row["updated_at"] = json!(time.to_rfc3339());
        Message::text(
            json!({"stream":"trade_updates","data":{"event":event,"order":row,
            "qty":qty,"price":px,"timestamp":time.to_rfc3339()}})
            .to_string(),
        )
    };
    let short = event == "fill";
    let total = if short {
        "4"
    } else if source == "zero" {
        "0"
    } else {
        "3"
    };
    let closing = frame(
        event,
        if short { "filled" } else { event },
        total,
        "1",
        "502",
        last,
    );
    let delivered = Rc::new(RefCell::new(Vec::new()));
    let observed = Rc::clone(&delivered);
    let handler = TypedHandler::from(move |event: &OrderEventAny| {
        if event.client_order_id() == local {
            observed.borrow_mut().push(event.event_type());
        }
    });
    msgbus::subscribe_order_events("events.order.*".into(), handler.clone(), None);
    let real = frame("partial_fill", "partially_filled", "3", "3", "499", first);
    socket.send(closing.clone()).await.unwrap();

    // Route through the execution engine that publishes strategy order events.
    let apply = |event: ExecutionEvent| match event {
        ExecutionEvent::Order(order) => harness.exec_engine().borrow_mut().process(&order),
        ExecutionEvent::Report(report) => harness
            .exec_engine()
            .borrow_mut()
            .reconcile_execution_report(&report),
        other => panic!("Unexpected order event {other:?}"),
    };
    let mut sequence = Vec::new();
    if initial == OrderStatus::Submitted {
        let accepted = next_order_event(&mut events).await;
        let expected_time = if short { last } else { first };
        assert!(
            matches!(&accepted, ExecutionEvent::Order(OrderEventAny::Accepted(e))
            if e.venue_order_id.as_str() == VENUE && e.ts_event == expected_time)
        );
        apply(accepted);
        sequence.push(OrderEventType::Accepted);
    }
    if short {
        apply(next_order_event(&mut events).await);
        let cache = cache.borrow();
        let order = cache.order(&local).unwrap();
        assert_eq!(order.filled_qty(), Quantity::from(1));
        assert_eq!(order.status(), OrderStatus::PartiallyFilled);
    }
    if source != "zero" {
        let reply = tokio::select! {
            request = reads.recv() => request.unwrap(),
            event = next_order_event(&mut events) => panic!("Order closed before backfill: {event:?}"),
        };
        // This independent WS frame must be delivered while HTTP is still waiting.
        stream_update(&mut socket, "LIVE-BARRIER", false).await;
        assert!(matches!(next_order_event(&mut events).await,
            ExecutionEvent::Report(ExecutionReport::Order(r)) if r.venue_order_id.as_str()=="LIVE-BARRIER"));
        assert!(client.is_connected());
        assert!(!cache.borrow().order(&local).unwrap().is_closed());
        let activity = json!({"id":"real-1","order_id":VENUE,"symbol":"SPY","side":"buy",
            "qty":"3","cum_qty":"3","price":"499","transaction_time":first.to_rfc3339()});
        if source == "rest" {
            let mut rows = vec![activity.clone(), activity];
            if short {
                rows.push(
                    json!({"id":"real-2","order_id":VENUE,"symbol":"SPY","side":"buy",
                    "qty":"1","cum_qty":"4","price":"502","transaction_time":last.to_rfc3339()}),
                );
            }
            reply.send(json!(rows)).unwrap();
        } else if source == "timeout" {
            tokio::time::sleep(Duration::from_secs(31)).await;
            assert!(client.is_connected());
            stream_update(&mut socket, "TIMEOUT-BARRIER", false).await;
            assert!(matches!(next_order_event(&mut events).await,
                    ExecutionEvent::Report(ExecutionReport::Order(r)) if r.venue_order_id.as_str()=="TIMEOUT-BARRIER"));
            let _ = reply.send(json!([]));
            assert!(
                tokio::time::timeout(Duration::from_secs(2), reads.recv())
                    .await
                    .is_err(),
                "a completed deadline must not start another fill read"
            );
            socket.send(real.clone()).await.unwrap();
        } else {
            socket.send(real.clone()).await.unwrap();
            // REST can replay the same execution after the stream resolved the order.
            apply(next_order_event(&mut events).await);
            let _ = reply.send(json!([activity]));
        }
    }
    if !cache.borrow().order(&local).unwrap().is_closed() {
        apply(next_order_event(&mut events).await);
    }
    let expected = match event {
        "canceled" => OrderStatus::Canceled,
        "expired" => OrderStatus::Expired,
        _ => OrderStatus::Filled,
    };
    {
        let cache = cache.borrow();
        let order = cache.order(&local).unwrap();
        assert_eq!(order.status(), expected);
        assert_eq!(order.filled_qty(), Quantity::from(total));
        let fills: Vec<_> = order
            .events()
            .iter()
            .filter_map(|event| match event {
                OrderEventAny::Filled(f) => Some((f.last_qty, f.last_px)),
                _ => None,
            })
            .collect();
        let mut expected_fills = Vec::new();
        if short {
            expected_fills.push((Quantity::from(1), Price::from("502")));
        }
        if source != "zero" {
            expected_fills.push((Quantity::from(3), Price::from("499")));
        }
        assert_eq!(fills, expected_fills);
        assert!(matches!(
            order.events().last().unwrap(),
            OrderEventAny::Canceled(_) | OrderEventAny::Expired(_) | OrderEventAny::Filled(_)
        ));
    }
    socket
        .send(frame("new", "new", "0", "0", "0", first))
        .await
        .unwrap();
    socket.send(closing).await.unwrap();
    if source != "zero" {
        socket.send(real).await.unwrap();
    }
    stream_update(&mut socket, "REPLAY-BARRIER", false).await;
    assert!(matches!(next_order_event(&mut events).await,
        ExecutionEvent::Report(ExecutionReport::Order(r)) if r.venue_order_id.as_str()=="REPLAY-BARRIER"));
    if short {
        sequence.push(OrderEventType::Filled);
    }
    if source != "zero" {
        sequence.push(OrderEventType::Filled);
    }
    match event {
        "canceled" => sequence.push(OrderEventType::Canceled),
        "expired" => sequence.push(OrderEventType::Expired),
        _ => {}
    }
    assert_eq!(*delivered.borrow(), sequence);
    msgbus::unsubscribe_order_events("events.order.*".into(), &handler);
    assert!(reads.try_recv().is_err());
    client.disconnect().await.unwrap();
    server.abort();
}

async fn next_order_event(events: &mut mpsc::UnboundedReceiver<ExecutionEvent>) -> ExecutionEvent {
    loop {
        let event = events.recv().await.unwrap();
        if !matches!(event, ExecutionEvent::Account(_)) {
            return event;
        }
    }
}

#[rstest]
#[case::accepted(StatusCode::FORBIDDEN, false)]
#[case::partial_fill(StatusCode::UNPROCESSABLE_ENTITY, true)]
#[tokio::test]
async fn confirmed_bracket_survives_late_submit_rejection(
    #[case] status: StatusCode,
    #[case] partial: bool,
) {
    tokio::time::timeout(
        Duration::from_secs(5),
        exercise_late_rejection(status, partial),
    )
    .await
    .expect("The confirmed bracket should remain available for cancellation");
}

async fn exercise_late_rejection(status: StatusCode, partial: bool) {
    use nautilus_common::messages::execution::CancelOrder;

    let mut root = bracket_row("ROOT-UUID", "ROOT", "limit", "buy", false);
    root["qty"] = json!("2");
    root["limit_price"] = json!("100");
    if partial {
        root["status"] = json!("partially_filled");
        root["filled_qty"] = json!("1");
    }
    let profit = bracket_row("EXIT-UUID", "BROKER-PROFIT", "limit", "sell", false);
    let stop = bracket_row("STOP-UUID", "BROKER-STOP", "stop", "sell", false);
    let mut nested = root.clone();
    nested["legs"] = json!([stop, profit]);
    let (posts, mut submitted) = mpsc::unbounded_channel();
    let (deletes, mut deleted) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders",
            get(|| async { Json(json!([])) }).post(async move || {
                let (reply, wait) = oneshot::channel();
                posts.send(reply).unwrap();
                wait.await.unwrap();
                (status, Json(json!({"message":"late rejection"})))
            }),
        )
        .route(
            "/v2/orders/{id}",
            get(async move |Path(id): Path<String>| {
                assert_eq!(id, "ROOT-UUID");
                Json(nested.clone())
            })
            .delete(async move |Path(id): Path<String>| {
                deletes.send(id).unwrap();
                StatusCode::NO_CONTENT
            }),
        );
    let mut instrument = equity_aapl();
    instrument.id = "SPY.ALPACA".into();
    let trader = TraderId::from("TEST-001");
    let orders = bracket_orders(trader, instrument.id, 2);
    let root_id = orders[0].client_order_id();
    let strategy = orders[0].strategy_id();
    let harness = ExecutionHarness::new(
        trader,
        "ALPACA".into(),
        "ALPACA-001".into(),
        instrument.into(),
    );
    let (mut client, mut socket, mut events, server) =
        connect(app, harness.cache().clone(), CancellationToken::new()).await;
    submit_bracket(&client, harness.cache(), orders);
    let release = submitted.recv().await.unwrap();
    let frame = |event, row: &Value| {
        Message::text(
            json!({"stream":"trade_updates","data":{
                "event":event,"order":row,"timestamp":TS,"qty":"1","price":"100"
            }})
            .to_string(),
        )
    };
    socket.send(frame("new", &profit)).await.unwrap();
    socket
        .send(frame(if partial { "partial_fill" } else { "new" }, &root))
        .await
        .unwrap();

    for _ in 0..(4 + usize::from(partial)) {
        let ExecutionEvent::Order(event) = next_order_event(&mut events).await else {
            panic!("Expected a tracked bracket event");
        };
        harness.exec_engine().borrow_mut().process(&event);
    }

    // Only the nested lookup after the POST can release the deferred child
    release.send(()).unwrap();
    assert!(matches!(
        next_order_event(&mut events).await,
        ExecutionEvent::Order(OrderEventAny::Accepted(event))
            if event.client_order_id.as_str() == "PROFIT" && event.venue_order_id.as_str() == "EXIT-UUID"
    ));
    {
        let cache = harness.cache().borrow();
        let order = cache.order(&root_id).unwrap();
        assert_eq!(order.venue_order_id(), Some("ROOT-UUID".into()));
        assert_eq!(order.filled_qty(), Quantity::from(i64::from(partial)));
        assert_eq!(
            order.status(),
            if partial {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Accepted
            }
        );
    }
    client
        .cancel_order(CancelOrder::new(
            trader,
            Some(client.client_id()),
            strategy,
            harness.instrument_id(),
            root_id,
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        ))
        .unwrap();
    assert_eq!(deleted.recv().await.unwrap(), "ROOT-UUID");
    client.disconnect().await.unwrap();
    server.abort();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeferredExit {
    RestFill,
    StreamFill,
    Reconnect,
    PartialThenCancel,
    Startup,
    UnboundedStartup,
}

fn cache_submitted_bracket(cache: &RefCell<Cache>, orders: [OrderAny; 3]) {
    for mut order in orders {
        order
            .apply(TestOrderEventStubs::submitted(&order, "ALPACA-001".into()))
            .unwrap();
        cache
            .borrow_mut()
            .add_order(order, None, Some("ALPACA".into()), false)
            .unwrap();
    }
}

#[tokio::test]
async fn held_stop_accepted_by_reconciliation_does_not_repeat_acceptance_on_activation() {
    let mut instrument = equity_aapl();
    instrument.id = "SPY.ALPACA".into();
    let trader = TraderId::from("TEST-001");
    let client_id = ClientId::from("ALPACA");
    let orders = bracket_orders(trader, instrument.id, 1);
    let stop_id = orders[2].client_order_id();
    let query = QueryOrder::new(
        trader,
        Some(client_id),
        orders[2].strategy_id(),
        instrument.id,
        stop_id,
        None,
        UUID4::new(),
        0.into(),
        None,
        None,
    );
    let harness = ExecutionHarness::new(trader, client_id, "ALPACA-001".into(), instrument.into());
    cache_submitted_bracket(harness.cache(), orders);
    let mut root = bracket_row("ROOT-UUID", "ROOT", "limit", "buy", true);
    let mut stop = bracket_row("STOP-UUID", "BROKER-STOP", "stop", "sell", false);
    stop["status"] = json!("held");
    stop["stop_price"] = json!("95");
    root["legs"] = json!([
        stop,
        bracket_row("EXIT-UUID", "BROKER-PROFIT", "limit", "sell", false)
    ]);
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000"})) }),
        )
        .route("/v2/orders", get(|| async { Json(json!([])) }))
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders:by_client_order_id",
            get(async move || Json(root.clone())),
        );
    let (mut client, mut socket, mut events, server) =
        connect(app, harness.cache().clone(), CancellationToken::new()).await;
    client.query_order(query).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(4), next_order_event(&mut events))
        .await
        .unwrap();
    let ExecutionEvent::Report(report) = report else {
        panic!("Expected the held order status");
    };
    harness
        .exec_engine()
        .borrow_mut()
        .reconcile_execution_report(&report);
    assert_eq!(
        harness.cache().borrow().order(&stop_id).unwrap().status(),
        OrderStatus::Accepted
    );

    for event in ["new", "canceled"] {
        stop["status"] = json!(event);
        socket
            .send(Message::text(
                json!({
                    "stream":"trade_updates","data":{"event":event,"order":stop,"timestamp":TS}
                })
                .to_string(),
            ))
            .await
            .unwrap();
    }
    let next = tokio::time::timeout(Duration::from_secs(4), next_order_event(&mut events))
        .await
        .unwrap();
    assert!(
        matches!(next, ExecutionEvent::Order(OrderEventAny::Canceled(e)) if e.client_order_id == stop_id),
        "Unexpected event after acceptance: {next:?}"
    );
    client.disconnect().await.unwrap();
    server.abort();
}

#[rstest]
#[tokio::test]
async fn bracket_exit_canceled_before_binding(
    #[values(
        DeferredExit::RestFill,
        DeferredExit::StreamFill,
        DeferredExit::Reconnect,
        DeferredExit::PartialThenCancel,
        DeferredExit::Startup,
        DeferredExit::UnboundedStartup
    )]
    recovery: DeferredExit,
) {
    tokio::time::timeout(Duration::from_secs(8), replay_bracket_exit(recovery))
        .await
        .expect("Deferred bracket exit did not resolve");
}

async fn replay_bracket_exit(recovery: DeferredExit) {
    let partial_first = recovery == DeferredExit::PartialThenCancel;
    let filled_qty = if partial_first { 2 } else { 1 };
    let qty = filled_qty + 1;
    let mut root = bracket_row("ROOT-UUID", "ROOT", "limit", "buy", false);
    let mut exit = bracket_row("EXIT-UUID", "BROKER-PROFIT", "limit", "sell", false);
    let mut stop = bracket_row("STOP-UUID", "BROKER-STOP", "stop", "sell", false);
    let ts = get_atomic_clock_realtime().get_time_ns().to_rfc3339();

    for row in [&mut root, &mut exit, &mut stop] {
        row["qty"] = json!(qty.to_string());
        row["created_at"] = json!(ts);
    }
    stop["status"] = json!("held");
    stop["stop_price"] = json!("95");
    exit["limit_price"] = json!("120");
    root["legs"] = json!([stop, exit]);
    let mut nested = root.clone();

    // The nested lookup includes the cancellation that followed the second execution
    if partial_first {
        nested["legs"][1]["status"] = json!("canceled");
        nested["legs"][1]["filled_qty"] = json!(filled_qty.to_string());
    }
    let (submissions, mut submitted) = mpsc::unbounded_channel();
    let (requests, mut reads) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/v2/account",
            get(|| async { Json(json!({"currency":"USD","cash":"10000","account_number":"001"})) }),
        )
        .route("/v2/positions", get(|| async { Json(json!([])) }))
        .route(
            "/v2/orders:by_client_order_id",
            get(async move || Json(nested.clone())),
        )
        .route(
            "/v2/orders",
            get(|| async { Json(json!([])) }).post(async move || {
                let (tx, rx) = oneshot::channel::<Value>();
                submissions.send(tx).unwrap();
                Json(rx.await.unwrap())
            }),
        )
        .route(
            "/v2/account/activities/FILL",
            get(async move |Query(q): Query<HashMap<String, String>>| {
                if !q.contains_key("order_id") {
                    return Json(json!([]));
                }
                assert_eq!(q["order_id"], "EXIT-UUID");
                let (tx, rx) = oneshot::channel::<Value>();
                requests.send(tx).unwrap();
                Json(rx.await.unwrap_or_else(|_| json!([])))
            }),
        );
    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut instrument = equity_aapl();
    instrument.id = "SPY.ALPACA".into();
    let orders = bracket_orders("TEST-001".into(), instrument.id, qty);
    let local = orders[1].client_order_id();
    cache
        .borrow_mut()
        .add_instrument(instrument.into())
        .unwrap();
    let restored = !matches!(recovery, DeferredExit::RestFill | DeferredExit::StreamFill);

    if restored {
        cache_submitted_bracket(&cache, orders.clone());
    }
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, mut socket, mut events, server) =
        connect_with_listener(app, cache.clone(), CancellationToken::new(), &ws).await;

    if !restored {
        submit_bracket(&client, &cache, orders);

        for _ in 0..3 {
            assert!(matches!(
                next_order_event(&mut events).await,
                ExecutionEvent::Order(OrderEventAny::Submitted(_))
            ));
        }
    }
    let frame = |event, row: &Value| {
        Message::text(
            json!({"stream":"trade_updates","data":{
                "event":event,"order":row,"timestamp":ts,"qty":"1","price":"120"
            }})
            .to_string(),
        )
    };
    socket.send(frame("new", &exit)).await.unwrap();
    let (event, status) = if partial_first {
        ("partial_fill", "partially_filled")
    } else {
        ("canceled", "canceled")
    };
    exit["status"] = json!(status);
    exit["filled_qty"] = json!(filled_qty.to_string());
    socket.send(frame(event, &exit)).await.unwrap();
    stream_update(&mut socket, "BEFORE-BIND", false).await;
    assert!(matches!(next_order_event(&mut events).await,
        ExecutionEvent::Report(ExecutionReport::Order(r)) if r.venue_order_id.as_str() == "BEFORE-BIND"));
    assert!(reads.try_recv().is_err());

    let activities = json!([{
        "id":"activity-1","order_id":"EXIT-UUID","symbol":"SPY","side":"sell",
        "qty":"1","cum_qty":"1","price":"120","transaction_time":ts
    }]);

    if matches!(
        recovery,
        DeferredExit::Startup | DeferredExit::UnboundedStartup
    ) {
        let window = (recovery == DeferredExit::Startup).then_some(5);
        let (status, ()) = tokio::join!(client.generate_mass_status(window), async {
            reads.recv().await.unwrap().send(activities).unwrap();
        });
        let status = status.unwrap().unwrap();
        let venue = VenueOrderId::from("EXIT-UUID");
        assert_eq!(
            status.order_reports()[&venue].order_status,
            OrderStatus::Canceled
        );
        assert_eq!(
            status.fill_reports()[&venue][0].client_order_id,
            Some(local)
        );
        assert!(reads.try_recv().is_err());
        client.disconnect().await.unwrap();
        server.abort();
        return;
    }
    let reconnect = recovery == DeferredExit::Reconnect || partial_first;
    if reconnect {
        drop(socket);
        socket = accept_private(&ws).await;
    } else {
        submitted.recv().await.unwrap().send(root).unwrap();
    }
    assert!(matches!(next_order_event(&mut events).await,
        ExecutionEvent::Order(OrderEventAny::Accepted(e)) if e.client_order_id == local));

    if partial_first {
        assert!(matches!(next_order_event(&mut events).await,
            ExecutionEvent::Order(OrderEventAny::Filled(e))
                if e.client_order_id == local && e.last_qty == Quantity::from(1)));
    }
    let reply = reads.recv().await.unwrap();
    assert_eq!(client.is_connected(), !reconnect);

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Account(_) => {}
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, _))
                if report.client_order_id != Some(local) => {}
            other => panic!("Premature exit outcome: {other:?}"),
        }
    }

    if !reconnect {
        // The other exit never became active. Its zero-fill cancellation is independent.
        stop["status"] = json!("canceled");
        socket.send(frame("canceled", &stop)).await.unwrap();
        assert!(matches!(next_order_event(&mut events).await,
            ExecutionEvent::Order(OrderEventAny::Canceled(e))
            if e.client_order_id.as_str() == "STOP" && e.venue_order_id == Some("STOP-UUID".into())));
    }

    if recovery == DeferredExit::StreamFill {
        exit["status"] = json!("partially_filled");
        socket.send(frame("partial_fill", &exit)).await.unwrap();
    } else {
        reply.send(activities).unwrap();
    }
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
        next_order_event(&mut events).await
    else {
        panic!("Expected the recovered exit and its cancellation");
    };
    assert_eq!(report.client_order_id, Some(local));
    assert_eq!(report.order_status, OrderStatus::Canceled);
    assert_eq!(report.filled_qty, Quantity::from(filled_qty));
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].client_order_id, Some(local));
    assert_eq!(fills[0].venue_order_id.as_str(), "EXIT-UUID");
    assert!(reads.try_recv().is_err());
    client.disconnect().await.unwrap();
    server.abort();
}
