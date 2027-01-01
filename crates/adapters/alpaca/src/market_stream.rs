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

//! Alpaca market feed authentication, subscriptions and event dispatch.

#[path = "option_wire.rs"]
mod option_wire;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use anyhow::Context;
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::SocketControlFactory;
use nautilus_model::{
    data::{BarType, Data, bar::BAR_SPEC_1_MINUTE_LAST},
    enums::AggregationSource,
    identifiers::{InstrumentId, Symbol},
};
use nautilus_network::{RECONNECTED, error::SendError, websocket::WebSocketClient};
use option_wire::OptionMessage;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep},
};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{
        credential::AlpacaCredentials,
        session::{Handshake, RetryHandshake, Session, StreamReceiver, handshake_frame},
        with_broker_code,
    },
    market_data::{
        INDEX_PRICE_PRECISION, IndexValue, STOCK_PRICE_PRECISION, StockBar, StockFeedRoute,
        StockQuote, StockStatus, StockTrade, quote_has_two_sides,
    },
    provider::instrument_id,
};

#[derive(Clone, Copy, Debug)]
pub(crate) enum StockChannel {
    Quotes,
    Trades,
    Bars,
    Statuses,
    Values,
}

const SUBSCRIPTION_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct StockSubscriptions {
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    quotes: BTreeSet<Symbol>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    trades: BTreeSet<Symbol>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    bars: BTreeSet<Symbol>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    statuses: BTreeSet<Symbol>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    values: BTreeSet<Symbol>,
}

impl StockSubscriptions {
    pub(crate) fn change(
        &mut self,
        channel: StockChannel,
        symbols: impl IntoIterator<Item = Symbol>,
        subscribe: bool,
    ) -> bool {
        let set = match channel {
            StockChannel::Quotes => &mut self.quotes,
            StockChannel::Trades => &mut self.trades,
            StockChannel::Bars => &mut self.bars,
            StockChannel::Statuses => &mut self.statuses,
            StockChannel::Values => &mut self.values,
        };
        let mut changed = false;
        for symbol in symbols {
            changed |= if subscribe {
                set.insert(symbol)
            } else {
                set.remove(&symbol)
            };
        }
        changed
    }

    fn for_feed(&self, feed: &str) -> Self {
        // Only the primary equity connection subscribes to CTA/UTP status.
        if matches!(feed, "sip" | "iex" | "indices") {
            self.clone()
        } else {
            Self {
                quotes: self.quotes.clone(),
                trades: self.trades.clone(),
                bars: self.bars.clone(),
                ..Self::default()
            }
        }
    }

    fn sets(&self) -> [&BTreeSet<Symbol>; 5] {
        [
            &self.quotes,
            &self.trades,
            &self.bars,
            &self.statuses,
            &self.values,
        ]
    }

    pub(crate) fn symbols(&self) -> impl Iterator<Item = &Symbol> {
        self.sets().into_iter().flatten()
    }

    fn sets_mut(&mut self) -> [&mut BTreeSet<Symbol>; 5] {
        [
            &mut self.quotes,
            &mut self.trades,
            &mut self.bars,
            &mut self.statuses,
            &mut self.values,
        ]
    }

    fn is_empty(&self) -> bool {
        self.sets().into_iter().all(BTreeSet::is_empty)
    }

    fn is_subset(&self, other: &Self) -> bool {
        self.sets()
            .into_iter()
            .zip(other.sets())
            .all(|(set, other)| set.is_subset(other))
    }

    fn extend(&mut self, other: &Self) {
        for (set, items) in self.sets_mut().into_iter().zip(other.sets()) {
            set.extend(items);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum SubscriptionAction {
    Subscribe,
    Unsubscribe,
}

#[derive(Debug, Serialize)]
struct SubscriptionRequest {
    action: SubscriptionAction,
    #[serde(flatten)]
    symbols: StockSubscriptions,
}

#[derive(Default)]
struct FeedSubscriptions {
    desired: StockSubscriptions,
    confirmed: StockSubscriptions,
    rejected: StockSubscriptions,
    limited: StockSubscriptions,
    retry_trades: bool,
    restoring: Option<StockSubscriptions>,
    pending: Option<SubscriptionRequest>,
}

impl FeedSubscriptions {
    fn set_desired(&mut self, desired: StockSubscriptions) {
        for (rejected, (old, new)) in self
            .rejected
            .sets_mut()
            .into_iter()
            .zip(self.desired.sets().into_iter().zip(desired.sets()))
        {
            rejected.retain(|symbol| old.contains(symbol) == new.contains(symbol));
        }
        self.desired = desired;
    }

    fn reconnect(&mut self, desired: StockSubscriptions) {
        // Restore previously confirmed subscriptions before retrying uncertain or rejected ones,
        // so an oversized batch cannot prevent healthy subscriptions from resuming.
        let confirmed = std::mem::take(&mut self.confirmed);
        *self = Self {
            desired,
            restoring: self.restoring.take().or(Some(confirmed)),
            ..Self::default()
        };
    }

    fn next_request(&mut self) -> Option<SubscriptionRequest> {
        use SubscriptionAction::{Subscribe, Unsubscribe};

        // Demand can shrink before the rejection arrives, even with no live symbols to release
        if !self.limited.is_subset(&self.desired) {
            self.limited = StockSubscriptions::default();
        }
        let desired = self.desired.sets();
        let confirmed = self.confirmed.sets();
        let rejected = self.rejected.sets();
        let limited = self.limited.sets();
        let mut symbols = StockSubscriptions::default();
        if let Some(restoring) = &self.restoring {
            for (i, set) in symbols.sets_mut().into_iter().enumerate() {
                set.extend(restoring.sets()[i].intersection(desired[i]).copied());
            }
            if !symbols.is_empty() {
                return Some(SubscriptionRequest {
                    action: Subscribe,
                    symbols,
                });
            }
            self.restoring = None;
        }

        // Unsubscribe first so its acknowledgement can free capacity for new subscriptions
        for (action, from, to) in [
            (Unsubscribe, desired, confirmed),
            (Subscribe, confirmed, desired),
        ] {
            for (i, set) in symbols.sets_mut().into_iter().enumerate() {
                set.extend(
                    to[i]
                        .difference(from[i])
                        .filter(|symbol| {
                            !rejected[i].contains(symbol) && !limited[i].contains(symbol)
                        })
                        .copied(),
                );
            }
            // Keep a trade retry separate even if new quotes arrived during the failed request
            if action == Subscribe
                && std::mem::take(&mut self.retry_trades)
                && !symbols.trades.is_empty()
            {
                symbols.quotes.clear();
            }
            if !symbols.is_empty() {
                return Some(SubscriptionRequest { action, symbols });
            }
        }
        None
    }

    fn handle_response(&mut self, feed: &str, response: SubscriptionResponse) {
        let pending = self.pending.take();
        let acknowledged = matches!(response, SubscriptionResponse::Confirmed(_));
        let limited = matches!(response, SubscriptionResponse::Rejected { code: 405 });
        let options = matches!(feed, "opra" | "indicative");
        match response {
            SubscriptionResponse::Confirmed(confirmed) => {
                if !self.limited.is_empty() {
                    let released = if options {
                        !self.confirmed.quotes.is_subset(&confirmed.quotes)
                    } else {
                        !self.confirmed.is_subset(&confirmed)
                    };
                    if released {
                        self.limited = StockSubscriptions::default();
                    }
                }
                self.confirmed = confirmed;
            }
            SubscriptionResponse::Rejected { code } => {
                log::warn!("Alpaca {feed} subscription request {pending:?} rejected (code {code})");
            }
        }
        let Some(request) = pending else { return };
        self.restoring = None;

        let adding = request.action == SubscriptionAction::Subscribe;
        let mut failed = request.symbols;
        if adding && limited {
            // A 405 rejects the entire frame. Options limit quotes, so let trades go separately.
            if options && !failed.quotes.is_empty() {
                self.retry_trades = !failed.trades.is_empty();
                failed.trades.clear();
            }
            self.limited.extend(&failed);
            return;
        }
        for (i, symbols) in failed.sets_mut().into_iter().enumerate() {
            let confirmed = self.confirmed.sets()[i];
            let desired = self.desired.sets()[i];
            symbols.retain(|symbol| {
                confirmed.contains(symbol) != adding && desired.contains(symbol) == adding
            });
        }
        if !failed.is_empty() {
            if acknowledged {
                log::warn!(
                    "Alpaca {feed} did not confirm {:?} for {failed:?}",
                    request.action
                );
            }
            self.rejected.extend(&failed);
        }
    }
}

#[derive(Debug)]
enum SubscriptionResponse {
    Confirmed(StockSubscriptions),
    Rejected { code: u16 },
}

impl SubscriptionResponse {
    fn from_error(code: Option<u16>) -> anyhow::Result<Self> {
        match code {
            Some(code @ (400 | 405 | 409 | 410)) => Ok(Self::Rejected { code }),
            _ => anyhow::bail!(with_broker_code("Alpaca market data stream error", code)),
        }
    }
}

#[derive(Deserialize)]
struct Header<'a> {
    #[serde(rename = "T")]
    kind: &'a str,
    #[serde(rename = "S")]
    symbol: Option<&'a str>,
    msg: Option<&'a str>,
    code: Option<u16>,
}

#[derive(Serialize)]
struct Authentication<'a> {
    action: &'static str,
    key: &'a str,
    secret: &'a str,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum WireFormat {
    Json,
    MsgPack,
}

impl WireFormat {
    async fn send(
        self,
        socket: &WebSocketClient,
        epoch: u64,
        request: &impl Serialize,
    ) -> anyhow::Result<()> {
        match self {
            Self::Json => {
                let request = serde_json::to_string(request)?;
                socket.send_text_on_connection(request, None, epoch).await?;
            }
            Self::MsgPack => {
                let request = rmp_serde::to_vec_named(request)?;
                socket
                    .send_bytes_on_connection(request, None, epoch)
                    .await?;
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct StockStream {
    pub(crate) session: Arc<Session>,
    input: StreamReceiver,
    credential: AlpacaCredentials,
    feed: &'static str,
    format: WireFormat,
    authenticated_epoch: u64,
}

impl StockStream {
    pub(crate) async fn connect_with_format(
        sockets: &SocketControlFactory,
        url: String,
        feed: &'static str,
        credential: AlpacaCredentials,
        proxy_url: Option<&str>,
        format: WireFormat,
    ) -> anyhow::Result<Self> {
        let headers = match format {
            WireFormat::Json => Vec::new(),
            WireFormat::MsgPack => {
                vec![("Content-Type".to_owned(), "application/msgpack".to_owned())]
            }
        };
        let control = sockets.control(format!("alpaca-{feed}-data-streams"));
        let (session, mut input) = Session::connect(url, headers, proxy_url, control)
            .await
            .with_context(|| format!("Connecting Alpaca {feed} stream"))?;
        let epoch = session
            .initial_handshake(
                &mut input,
                &MarketHandshake {
                    credential: &credential,
                    feed,
                    format,
                    reconnecting: false,
                },
            )
            .await?;
        session.mark_ready(epoch);
        Ok(Self {
            session,
            input,
            credential,
            feed,
            format,
            authenticated_epoch: epoch,
        })
    }

    pub(crate) async fn run(
        mut self,
        mut subscriptions: watch::Receiver<StockSubscriptions>,
        sender: EventSender<DataEvent>,
        cancel: CancellationToken,
        refresh: Arc<Notify>,
        sip_with_overnight: bool,
    ) {
        let route = StockFeedRoute::for_feed(self.feed, sip_with_overnight);
        let result = self
            .run_session(&mut subscriptions, &sender, cancel, refresh, route)
            .await;
        if let Err(ref error) = result {
            log::error!("Alpaca {} stream stopped: {error:#}", self.feed);
        }
        self.session.finish(&result).await;
    }

    async fn run_session(
        &mut self,
        subscriptions: &mut watch::Receiver<StockSubscriptions>,
        sender: &EventSender<DataEvent>,
        cancel: CancellationToken,
        refresh: Arc<Notify>,
        route: StockFeedRoute,
    ) -> anyhow::Result<()> {
        let mut state = FeedSubscriptions {
            desired: subscriptions.borrow_and_update().for_feed(self.feed),
            ..FeedSubscriptions::default()
        };
        let mut synchronize = true;
        let deadline = sleep(Duration::ZERO);
        tokio::pin!(deadline);
        loop {
            if synchronize {
                synchronize = false;
                self.synchronize(&mut state, subscriptions).await?;
                if state.pending.is_some() {
                    deadline
                        .as_mut()
                        .reset(Instant::now() + SUBSCRIPTION_TIMEOUT);
                }
            }
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                changed = subscriptions.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                    state.set_desired(subscriptions.borrow_and_update().for_feed(self.feed));
                    synchronize = state.pending.is_none();
                }
                () = &mut deadline, if state.pending.is_some() => {
                    let pending = state.pending.take();
                    log::warn!("Alpaca {} subscription acknowledgement timed out for {pending:?}", self.feed);
                    if self.authenticated_epoch == self.session.socket.connection_epoch() {
                        let _ = self.session.socket.request_reconnect();
                    }
                }
                received = self.input.recv() => {
                    let Some((message_epoch, frame)) = received else { return Ok(()) };
                    if frame.is_control() { continue; }
                    let payload = frame.as_bytes();
                    if payload == RECONNECTED.as_bytes() {
                        if message_epoch == self.authenticated_epoch || !self.session.is_current(message_epoch) {
                            continue;
                        }
                        let protocol = MarketHandshake {
                            credential: &self.credential,
                            feed: self.feed,
                            format: self.format,
                            reconnecting: true,
                        };
                        self.authenticated_epoch = tokio::select! {
                            () = cancel.cancelled() => return Ok(()),
                            result = self.session.authenticate(&mut self.input, &protocol) => result?,
                        };
                        self.session.mark_ready(self.authenticated_epoch);
                        state.reconnect(subscriptions.borrow_and_update().for_feed(self.feed));
                        refresh.notify_one();
                        synchronize = true;
                    } else if message_epoch == self.authenticated_epoch {
                        let response = match self.format {
                            WireFormat::Json => dispatch(payload, sender, route)?,
                            WireFormat::MsgPack => dispatch_options(payload, sender)?,
                        };
                        if let Some(response) = response
                            && message_epoch == self.session.socket.connection_epoch()
                        {
                            state.handle_response(self.feed, response);
                            synchronize = true;
                        }
                    }
                }
            }
        }
    }

    async fn synchronize(
        &self,
        state: &mut FeedSubscriptions,
        subscriptions: &mut watch::Receiver<StockSubscriptions>,
    ) -> anyhow::Result<()> {
        let epoch = self.authenticated_epoch;
        if !self.session.is_current(epoch) {
            return Ok(());
        }
        // A broker response can win select! while newer demand is already available.
        if matches!(subscriptions.has_changed(), Ok(true)) {
            state.set_desired(subscriptions.borrow_and_update().for_feed(self.feed));
        }
        if let Some(request) = state.next_request() {
            match self
                .format
                .send(&self.session.socket, epoch, &request)
                .await
            {
                Ok(()) => state.pending = Some(request),
                Err(e) if subscription_interrupted(&e, self.session.is_current(epoch)) => {
                    log::debug!("Alpaca {} subscription interrupted: {e}", self.feed);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

// The writer can report a failed write before it signals reconnect
fn subscription_interrupted(error: &anyhow::Error, connection_current: bool) -> bool {
    !connection_current
        || matches!(
            error.downcast_ref::<SendError>(),
            Some(SendError::ConnectionChanged | SendError::BrokenPipe(_) | SendError::WriteTimeout)
        )
}

struct MarketHandshake<'a> {
    credential: &'a AlpacaCredentials,
    feed: &'static str,
    format: WireFormat,
    reconnecting: bool,
}

impl Handshake for MarketHandshake<'_> {
    async fn exchange(
        &self,
        socket: &WebSocketClient,
        rx: &mut StreamReceiver,
        epoch: u64,
    ) -> anyhow::Result<()> {
        let Self {
            credential,
            feed,
            format,
            reconnecting,
        } = *self;
        format
            .send(
                socket,
                epoch,
                &Authentication {
                    action: "auth",
                    key: credential.key(),
                    secret: credential.secret(),
                },
            )
            .await
            .map_err(|_| RetryHandshake::Interrupted)?;
        loop {
            let frame = handshake_frame(rx, epoch).await?;
            let headers: Vec<Header<'_>> = match format {
                WireFormat::Json => serde_json::from_slice(frame.as_bytes()).ok(),
                WireFormat::MsgPack => rmp_serde::from_slice(frame.as_bytes()).ok(),
            }
            .with_context(|| format!("Invalid Alpaca {feed} authentication response"))?;
            for header in headers {
                match (header.kind, header.msg, header.code) {
                    ("success", Some("authenticated"), _) => return Ok(()),
                    ("error", _, Some(404)) => {
                        return Err(RetryHandshake::Timeout.into());
                    }
                    // The previous connection can still occupy the feed's connection slot.
                    ("error", _, Some(code @ (406 | 500))) if reconnecting => {
                        log::warn!(
                            "Alpaca {feed} reauthentication failed (code {code}), reconnecting"
                        );
                        return Err(RetryHandshake::Rejected(code).into());
                    }
                    ("error", _, code) => anyhow::bail!(
                        "Alpaca {feed} stream {}",
                        with_broker_code("authentication rejected", code)
                    ),
                    _ => {}
                }
            }
        }
    }
}

fn dispatch(
    body: &[u8],
    sender: &EventSender<DataEvent>,
    route: StockFeedRoute,
) -> anyhow::Result<Option<SubscriptionResponse>> {
    let mut response = None;
    for message in serde_json::from_slice::<Vec<&RawValue>>(body)? {
        let raw = message.get();

        // The SIP feed normally puts T first. Use the header decoder for other JSON layouts
        let (channel, known_id) = if raw.starts_with(r#"{"T":"q","#) {
            (StockChannel::Quotes, None)
        } else if raw.starts_with(r#"{"T":"t","#) {
            (StockChannel::Trades, None)
        } else if raw.starts_with(r#"{"T":"b","#) {
            (StockChannel::Bars, None)
        } else {
            let header: Header<'_> = serde_json::from_str(raw)?;
            let channel = match header.kind {
                "q" => StockChannel::Quotes,
                "t" => StockChannel::Trades,
                "b" => StockChannel::Bars,
                "s" => StockChannel::Statuses,
                "v" if route == StockFeedRoute::Indices => StockChannel::Values,
                "subscription" => {
                    response = Some(SubscriptionResponse::Confirmed(serde_json::from_str(raw)?));
                    continue;
                }
                "error" => {
                    response = Some(SubscriptionResponse::from_error(header.code)?);
                    continue;
                }
                _ => continue,
            };
            let symbol = header
                .symbol
                .context("Missing symbol in Alpaca market message")?;
            (channel, Some(instrument_id(symbol)?))
        };

        let ts_init = Some(get_atomic_clock_realtime().get_time_ns());
        let data = match channel {
            StockChannel::Quotes => {
                let (id, quote) = StockQuote::from_stream(raw, known_id)?;
                Data::Quote(quote.tick(id, STOCK_PRICE_PRECISION, ts_init)?)
            }
            StockChannel::Trades => {
                let (id, trade) = StockTrade::from_stream(raw, known_id)?;
                Data::Trade(trade.tick(id, ts_init)?)
            }
            StockChannel::Statuses => {
                let (id, row) = StockStatus::from_stream(raw, known_id)?;
                let Some(status) = row.status(id, ts_init)? else {
                    continue;
                };
                Data::InstrumentStatus(status)
            }
            StockChannel::Values => {
                let (id, row) = IndexValue::from_stream(raw, known_id)?;
                Data::IndexPrice(row.update(id, ts_init)?)
            }
            StockChannel::Bars => {
                let (id, bar) = StockBar::from_stream(raw, known_id)?;
                let (bar_type, precision) = if route == StockFeedRoute::Indices {
                    (index_bar_type(id), INDEX_PRICE_PRECISION)
                } else {
                    (live_bar_type(id), STOCK_PRICE_PRECISION)
                };
                Data::Bar(bar.bar(bar_type, precision, ts_init)?)
            }
        };
        if matches!(route, StockFeedRoute::Sip | StockFeedRoute::Overnight) {
            let event_time = match &data {
                Data::Quote(quote) => Some(quote.ts_event),
                Data::Trade(trade) => Some(trade.ts_event),
                Data::Bar(bar) => Some(bar.ts_event),
                _ => None,
            };
            if event_time.is_some_and(|ts_event| !route.accepts(ts_event)) {
                continue;
            }
        }
        publish_market_data(sender, data)?;
    }
    Ok(response)
}

fn dispatch_options(
    body: &[u8],
    sender: &EventSender<DataEvent>,
) -> anyhow::Result<Option<SubscriptionResponse>> {
    for message in rmp_serde::from_slice::<Vec<OptionMessage<'_>>>(body)? {
        match message.kind {
            "subscription" => {
                // Alpaca sends subscription snapshots in single-message frames
                let [confirmed] = rmp_serde::from_slice::<[StockSubscriptions; 1]>(body)?;
                return Ok(Some(SubscriptionResponse::Confirmed(confirmed)));
            }
            "error" => {
                return SubscriptionResponse::from_error(message.code).map(Some);
            }
            _ => {}
        }
        if let Some(data) = message.data()? {
            publish_market_data(sender, data)?;
        }
    }
    Ok(None)
}

fn publish_market_data(sender: &EventSender<DataEvent>, data: Data) -> anyhow::Result<()> {
    // A withdrawn quote side must not act as a zero-price trigger in the order emulator.
    if let Data::Quote(quote) = &data
        && !quote_has_two_sides(quote)
    {
        return Ok(());
    }
    sender
        .send(DataEvent::Data(data))
        .context("Sending Alpaca market data")
}

pub(crate) fn index_bar_type(id: InstrumentId) -> BarType {
    use nautilus_model::{data::BarSpecification, enums::PriceType};
    let spec = BarSpecification {
        price_type: PriceType::Index,
        ..BAR_SPEC_1_MINUTE_LAST
    };
    BarType::new(id, spec, AggregationSource::External)
}

pub(crate) fn live_bar_type(id: InstrumentId) -> BarType {
    BarType::new(id, BAR_SPEC_1_MINUTE_LAST, AggregationSource::External)
}

#[cfg(test)]
mod tests {
    use futures_util::{SinkExt, StreamExt};
    use nautilus_common::{
        live::runner::set_system_event_sender,
        messages::{SystemEvent, system::SocketState},
    };
    use nautilus_core::datetime::iso8601_to_unix_nanos;
    use nautilus_model::enums::MarketStatusAction;
    use rstest::rstest;
    use serde_json::{Value, json};
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::mpsc,
    };
    use tokio_tungstenite::{
        WebSocketStream, accept_async, accept_hdr_async,
        tungstenite::{
            Message,
            handshake::server::{Request, Response},
        },
    };

    use super::*;
    use crate::common::{ALPACA, ALPACA_CLIENT_ID, enums::AlpacaEnvironment};

    const MIXED: &str = include_str!("../test_data/stock_stream_mixed.json");

    #[rstest]
    fn dispatch_preserves_mixed_stock_order_and_precision() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        dispatch(MIXED.as_bytes(), &tx.into(), StockFeedRoute::All).unwrap();

        let DataEvent::Data(Data::Quote(quote)) = rx.try_recv().unwrap() else {
            panic!("expected quote first");
        };
        let DataEvent::Data(Data::Trade(trade)) = rx.try_recv().unwrap() else {
            panic!("expected trade second");
        };
        let DataEvent::Data(Data::Bar(bar)) = rx.try_recv().unwrap() else {
            panic!("expected bar third");
        };

        assert_eq!(quote.instrument_id.to_string(), "SPY.ALPACA");
        assert_eq!(quote.bid_price.to_string(), "12.34567891");
        assert_eq!(quote.ask_price.to_string(), "12.34567899");
        assert_eq!(quote.bid_size.to_string(), "1.50");
        assert_eq!(quote.ask_size.to_string(), "2.25");
        assert_eq!(
            quote.ts_event,
            iso8601_to_unix_nanos("2026-11-23T20:59:59.123456789Z").unwrap()
        );
        assert_eq!(trade.instrument_id.to_string(), "QQQ.ALPACA");
        assert_eq!(trade.price.to_string(), "513.1250");
        assert_eq!(trade.size.to_string(), "2.5");
        assert_eq!(
            bar.bar_type.to_string(),
            "AAPL.ALPACA-1-MINUTE-LAST-EXTERNAL"
        );
        assert_eq!(bar.close.to_string(), "203.0000");
        assert_eq!(bar.volume.to_string(), "71");
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case::before_maintenance("2026-12-07T19:59:00-05:00", "sip")]
    #[case::ats_start("2026-12-06T20:00:00-05:00", "boats")]
    #[case::ats_last_bar("2026-12-06T20:59:00-05:00", "boats")]
    #[case::sip_overnight_start("2026-12-06T21:00:00-05:00", "sip")]
    #[case::sip_last_overnight_bar("2026-12-07T03:59:00-05:00", "sip")]
    #[case::sip_pre_market_start("2026-12-07T04:00:00-05:00", "sip")]
    #[case::summer_ats_start("2027-06-06T20:00:00-04:00", "boats")]
    #[case::summer_sip_start("2027-06-06T21:00:00-04:00", "sip")]
    fn dual_feeds_publish_only_the_selected_quotes_trades_and_bars(
        #[case] time: &str,
        #[case] expected_feed: &str,
    ) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sender = tx.into();
        for (feed, price) in [("sip", 100), ("boats", 101)] {
            let rows = json!([
                {"T":"q", "S":"SPY", "t":time, "bp":price, "ap":price+1, "bs":1, "as":2},
                {"T":"t", "S":"SPY", "t":time, "p":price, "s":1, "i":1, "x":"D"},
                {"T":"b", "S":"SPY", "t":time, "o":price, "h":price, "l":price, "c":price, "v":1}
            ]);
            dispatch(
                &serde_json::to_vec(&rows).unwrap(),
                &sender,
                StockFeedRoute::for_feed(feed, true),
            )
            .unwrap();
        }

        let ts_event = iso8601_to_unix_nanos(time).unwrap();
        let price = if expected_feed == "sip" {
            "100.0000"
        } else {
            "101.0000"
        };
        let spy = instrument_id("SPY").unwrap();
        let DataEvent::Data(Data::Quote(quote)) = rx.try_recv().unwrap() else {
            panic!("Expected SPY quote");
        };
        let DataEvent::Data(Data::Trade(trade)) = rx.try_recv().unwrap() else {
            panic!("Expected SPY trade");
        };
        let DataEvent::Data(Data::Bar(bar)) = rx.try_recv().unwrap() else {
            panic!("Expected SPY minute bar");
        };
        assert_eq!(quote.instrument_id, spy);
        assert_eq!(trade.instrument_id, spy);
        assert_eq!(bar.bar_type.instrument_id(), spy);
        assert_eq!(
            [quote.ts_event, trade.ts_event, bar.ts_event],
            [ts_event; 3]
        );
        assert_eq!(
            [
                quote.bid_price.to_string(),
                trade.price.to_string(),
                bar.close.to_string()
            ],
            [price.to_owned(), price.to_owned(), price.to_owned()]
        );
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case::sip(WireFormat::Json, "AAPL")]
    #[case::opra(WireFormat::MsgPack, "AAPL261218C00250000")]
    fn publishes_only_two_sided_live_quotes(#[case] format: WireFormat, #[case] symbol: &str) {
        let quotes: Vec<_> = [
            (0.0, 0, 2.84, 5),
            (2.80, 3, 0.0, 0),
            (0.0, 3, 2.84, 5),
            (2.80, 3, 0.0, 5),
            (2.80, 0, 2.84, 5),
            (2.80, 3, 2.84, 0),
            (2.84, 3, 2.84, 5),
        ]
        .into_iter()
        .map(|(bid, bid_size, ask, ask_size)| {
            json!({
                "T":"q", "S":symbol, "t":"2026-11-23T15:00:00Z",
                "bp":bid, "bs":bid_size, "ap":ask, "as":ask_size,
            })
        })
        .collect();
        let (tx, mut rx) = mpsc::unbounded_channel();
        match format {
            WireFormat::Json => dispatch(
                &serde_json::to_vec(&quotes).unwrap(),
                &tx.into(),
                StockFeedRoute::All,
            ),
            WireFormat::MsgPack => {
                dispatch_options(&rmp_serde::to_vec_named(&quotes).unwrap(), &tx.into())
            }
        }
        .unwrap();

        let DataEvent::Data(Data::Quote(locked)) = rx.try_recv().unwrap() else {
            panic!("Expected locked quote")
        };
        assert_eq!(locked.bid_price, locked.ask_price);
        assert!(locked.bid_price.is_positive());
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case(r#"{"T":"error","code":500,"msg":"internal error"}"#, "code 500")]
    #[case(r#"{"T":"q","T":"error"}"#, "duplicate field `T`")]
    #[case(r#"{"T":"b","S":"AAA","S":"BBB"}"#, "duplicate field `S`")]
    #[case(r#"{"T":"t","code":"bad"}"#, "u16")]
    #[case(r#"{"T":"q","msg":42}"#, "borrowed string")]
    fn dispatch_stops_at_the_first_invalid_stock_row(#[case] row: &str, #[case] reason: &str) {
        let rows: Vec<&RawValue> = serde_json::from_str(MIXED).unwrap();
        let quote = rows[0].get();
        let batch = format!("[{quote},{row},{quote}]");
        let (tx, mut rx) = mpsc::unbounded_channel();

        let error = dispatch(batch.as_bytes(), &tx.into(), StockFeedRoute::All).unwrap_err();

        assert!(error.to_string().contains(reason), "{error:#}");
        assert!(matches!(rx.try_recv(), Ok(DataEvent::Data(Data::Quote(_)))));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case("B", "2", Some(MarketStatusAction::Halt), Some(false))]
    #[case("A", "3", Some(MarketStatusAction::Trading), Some(true))]
    #[case("C", "P", Some(MarketStatusAction::Pause), Some(false))]
    #[case("B", "F", None, None)] // LULD indicator alone does not establish a halt.
    #[case("A", "7", None, None)] // Imbalance
    #[case("C", "?", None, None)]
    fn stock_status_maps_only_trading_transitions(
        #[case] tape: &str,
        #[case] code: &str,
        #[case] action: Option<MarketStatusAction>,
        #[case] trading: Option<bool>,
    ) {
        let status = json!({"T":"s", "S":"SPY", "z":tape, "sc":code, "t":"2026-11-27T16:31:00Z"});
        let quote: Vec<Value> = serde_json::from_str(MIXED).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        dispatch(
            &serde_json::to_vec(&json!([status, quote[0]])).unwrap(),
            &tx.into(),
            StockFeedRoute::All,
        )
        .unwrap();
        if let Some(action) = action {
            let DataEvent::Data(Data::InstrumentStatus(row)) = rx.try_recv().unwrap() else {
                panic!("Expected SPY status");
            };
            assert_eq!(row.instrument_id, instrument_id("SPY").unwrap());
            assert_eq!(row.action, action);
            assert_eq!(row.is_trading, trading);
            assert_eq!(row.is_quoting, None);
            assert_eq!(row.reason, None);
            assert_eq!(row.trading_event.unwrap().as_str(), code);
        }
        assert!(matches!(rx.try_recv(), Ok(DataEvent::Data(Data::Quote(_)))));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case("sip", true)]
    #[case("iex", true)]
    #[case("boats", false)]
    #[case("overnight", false)]
    fn stock_status_uses_the_primary_feed(#[case] feed: &str, #[case] primary: bool) {
        let mut subscriptions = StockSubscriptions::default();
        let symbol = Symbol::from("SPY");
        subscriptions.change(StockChannel::Statuses, [symbol], true);
        subscriptions.change(StockChannel::Quotes, [symbol], true);
        let desired = subscriptions.for_feed(feed);
        assert_eq!(desired.statuses.contains(&symbol), primary);
        assert!(desired.quotes.contains(&symbol));
    }

    #[rstest]
    fn subscription_changes_preserve_both_wire_formats() {
        let mut before = StockSubscriptions::default();
        let qqq = Symbol::from("QQQ");
        let option = Symbol::from("NVDA261120C00157500");
        assert!(before.change(StockChannel::Quotes, [qqq], true));
        assert!(!before.change(StockChannel::Quotes, [qqq], true));
        assert!(!before.change(StockChannel::Trades, [qqq], false));

        let mut after = before.clone();
        assert!(after.change(StockChannel::Quotes, [qqq], false));
        assert!(after.change(StockChannel::Trades, [option], true));
        let mut state = FeedSubscriptions {
            confirmed: before,
            desired: after.clone(),
            ..FeedSubscriptions::default()
        };
        for (expected, confirmed) in [
            (
                json!({"action": "unsubscribe", "quotes": ["QQQ"]}),
                StockSubscriptions::default(),
            ),
            (
                json!({"action": "subscribe", "trades": ["NVDA261120C00157500"]}),
                after,
            ),
        ] {
            let request = state.next_request().unwrap();
            assert_eq!(serde_json::to_value(&request).unwrap(), expected);
            let msgpack = rmp_serde::to_vec_named(&request).unwrap();
            let decoded: serde_json::Value = rmp_serde::from_slice(&msgpack).unwrap();
            assert_eq!(decoded, expected);
            state.pending = Some(request);
            state.handle_response("test", SubscriptionResponse::Confirmed(confirmed));
        }
        assert!(state.next_request().is_none());
    }

    #[rstest]
    #[case::connection_changed(SendError::ConnectionChanged.into(), true)]
    #[case::broken_pipe(SendError::BrokenPipe("connection reset".into()).into(), true)]
    #[case::write_timeout(SendError::WriteTimeout.into(), true)]
    #[case::wait_timeout(SendError::Timeout.into(), false)]
    #[case::buffer_full(SendError::BufferFull.into(), false)]
    #[case::invalid_input(SendError::InvalidInput("invalid key".into()).into(), false)]
    #[case::closed(SendError::Closed.into(), false)]
    #[case::serialization(anyhow::anyhow!("serialization failed"), false)]
    fn subscription_errors_respect_connection_state(
        #[case] error: anyhow::Error,
        #[case] interrupted: bool,
    ) {
        assert_eq!(subscription_interrupted(&error, true), interrupted);
        assert!(subscription_interrupted(&error, false));
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ReconnectCase {
        AddSymbol,
        Resubscribe,
        DropRestoreAck,
    }

    #[rstest]
    #[case::sip(WireFormat::Json, "sip", ["SPY", "QQQ", "NVDA"])]
    #[case::opra(
        WireFormat::MsgPack,
        "opra",
        ["SPY270115C00650000", "QQQ270115C00600000", "NVDA270115C00170000"]
    )]
    #[tokio::test]
    async fn restores_quotes_after_unacknowledged_unsubscribe(
        #[case] format: WireFormat,
        #[case] feed: &'static str,
        #[case] symbols: [&str; 3],
        #[values(
            ReconnectCase::AddSymbol,
            ReconnectCase::Resubscribe,
            ReconnectCase::DropRestoreAck
        )]
        scenario: ReconnectCase,
    ) {
        let [keep, removed, added] = symbols;
        tokio::time::timeout(Duration::from_secs(15), async {
            let (mut fixture, mut socket) = MarketFixture::start(format, feed).await;
            let change_quotes = |symbols: &[&str], subscribe| {
                fixture.subscriptions.send_modify(|desired| {
                    assert!(desired.change(
                        StockChannel::Quotes,
                        symbols.iter().map(|&symbol| Symbol::from(symbol)),
                        subscribe,
                    ));
                });
            };

            change_quotes(&[keep, removed], true);
            assert_eq!(
                receive_market(&mut socket, format).await,
                subscribe_quotes(&[removed, keep]),
            );
            send_market(&mut socket, format, quote_subscriptions(&[removed, keep])).await;
            send_market(&mut socket, format, quote_update(keep)).await;
            expect_quote(&mut fixture.events, keep).await;

            change_quotes(&[removed], false);
            assert_eq!(
                receive_market(&mut socket, format).await,
                json!({"action": "unsubscribe", "quotes": [removed]}),
            );
            drop(socket);

            let mut socket = accept_market_socket(&fixture.listener, format).await;
            change_quotes(&[added], true);
            let mut restored = vec![keep];
            if scenario == ReconnectCase::Resubscribe {
                change_quotes(&[removed], true);
                restored.insert(0, removed);
            }
            authenticate_market(&mut socket, format).await;
            let restore = subscribe_quotes(&restored);
            assert_eq!(receive_market(&mut socket, format).await, restore);

            if scenario == ReconnectCase::DropRestoreAck {
                drop(socket);
                socket = accept_market(&fixture.listener, format).await;
                assert_eq!(receive_market(&mut socket, format).await, restore);
            }

            send_market(&mut socket, format, quote_subscriptions(&restored)).await;
            assert_eq!(
                receive_market(&mut socket, format).await,
                subscribe_quotes(&[added]),
            );
            send_market(&mut socket, format, quote_update(keep)).await;
            expect_quote(&mut fixture.events, keep).await;

            restored.push(added);
            send_market(&mut socket, format, quote_subscriptions(&restored)).await;
            for symbol in restored {
                send_market(&mut socket, format, quote_update(symbol)).await;
                expect_quote(&mut fixture.events, symbol).await;
            }
            fixture.stop().await;
        })
        .await
        .expect("Market stream did not resume after the interrupted unsubscribe");
    }

    #[rstest]
    #[case(WireFormat::Json, ["SPY", "QQQ", "NVDA"])]
    #[case(WireFormat::MsgPack, ["SPY270115C00650000", "QQQ270115C00600000", "NVDA270115C00170000"])]
    #[tokio::test]
    async fn preserves_confirmed_quotes_after_subscription_rejection(
        #[case] format: WireFormat,
        #[case] symbols: [&str; 3],
    ) {
        tokio::time::timeout(
            Duration::from_secs(15),
            exercise_subscription_rejection(format, symbols),
        )
        .await
        .expect("Market stream did not finish the expected subscription changes");
    }

    async fn exercise_subscription_rejection(
        format: WireFormat,
        [first, rejected, next]: [&str; 3],
    ) {
        let (mut fixture, mut socket) = MarketFixture::start(format, "test").await;
        let change = |symbol, add| {
            fixture.subscriptions.send_modify(|desired| {
                assert!(desired.change(StockChannel::Quotes, [Symbol::from(symbol)], add));
            });
        };
        let rejection = json!([{"T": "error", "code": 405, "msg": "symbol limit exceeded"}]);
        let quote = quote_update(first);

        change(first, true);
        assert_eq!(
            receive_market(&mut socket, format).await,
            subscribe_quotes(&[first])
        );
        send_market(&mut socket, format, quote_subscriptions(&[first])).await;
        change(rejected, true);
        assert_eq!(
            receive_market(&mut socket, format).await,
            subscribe_quotes(&[rejected])
        );
        send_market(&mut socket, format, rejection.clone()).await;
        send_market(&mut socket, format, quote.clone()).await;
        expect_quote(&mut fixture.events, first).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), socket.next())
                .await
                .is_err(),
            "Expected no resubmission or disconnection after the rejection",
        );

        change(next, true);
        assert_eq!(
            receive_market(&mut socket, format).await,
            subscribe_quotes(&[next])
        );
        send_market(&mut socket, format, quote_subscriptions(&[first, next])).await;
        send_market(&mut socket, format, quote.clone()).await;
        expect_quote(&mut fixture.events, first).await;
        drop(socket);

        let mut socket = accept_market(&fixture.listener, format).await;
        assert_eq!(
            receive_market(&mut socket, format).await,
            subscribe_quotes(&[next, first])
        );
        send_market(&mut socket, format, quote_subscriptions(&[first, next])).await;
        assert_eq!(
            receive_market(&mut socket, format).await,
            subscribe_quotes(&[rejected])
        );
        send_market(&mut socket, format, rejection).await;
        send_market(&mut socket, format, quote).await;
        expect_quote(&mut fixture.events, first).await;

        fixture.subscriptions.send_modify(|desired| {
            desired.change(
                StockChannel::Quotes,
                [Symbol::from(rejected), Symbol::from(next)],
                false,
            );
        });
        assert_eq!(
            receive_market(&mut socket, format).await,
            json!({"action": "unsubscribe", "quotes": [next]})
        );
        send_market(&mut socket, format, quote_subscriptions(&[first])).await;

        fixture.stop().await;
    }

    #[rstest]
    fn smaller_batch_retries_only_outstanding_quotes(
        #[values(false, true)] shrink_before_rejection: bool,
    ) {
        let mut state = FeedSubscriptions::default();
        let mut desired = StockSubscriptions::default();
        let [first, second, third] = ["AAPL", "MSFT", "SPY"].map(Symbol::from);
        desired.change(StockChannel::Quotes, [first], true);
        state.set_desired(desired.clone());
        state.pending = state.next_request();
        state.handle_response("iex", SubscriptionResponse::Rejected { code: 409 });

        desired.change(StockChannel::Quotes, [second, third], true);
        state.set_desired(desired.clone());
        state.pending = state.next_request();
        desired.change(StockChannel::Quotes, [second], false);
        if shrink_before_rejection {
            state.set_desired(desired.clone());
        }
        state.handle_response("iex", SubscriptionResponse::Rejected { code: 405 });
        if !shrink_before_rejection {
            assert!(state.next_request().is_none());
            state.set_desired(desired);
        }
        let request = state.next_request().unwrap();
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            subscribe_quotes(&["SPY"])
        );
        state.pending = Some(request);
        state.handle_response("iex", SubscriptionResponse::Rejected { code: 405 });
        assert!(state.next_request().is_none());
    }

    #[rstest]
    fn quote_limit_waits_for_confirmed_release(#[values(false, true)] release_before_error: bool) {
        let [old, new] = ["AAPL", "SPY"].map(Symbol::from);
        let mut desired = StockSubscriptions::default();
        desired.change(StockChannel::Quotes, [old], true);
        let mut state = FeedSubscriptions {
            confirmed: desired.clone(),
            ..Default::default()
        };
        desired.change(StockChannel::Quotes, [new], true);
        state.set_desired(desired.clone());
        state.pending = state.next_request();
        desired.change(StockChannel::Quotes, [old], false);
        if release_before_error {
            state.set_desired(desired.clone());
        }
        state.handle_response("iex", SubscriptionResponse::Rejected { code: 405 });
        if !release_before_error {
            state.set_desired(desired);
        }

        let release = state.next_request().unwrap();
        assert_eq!(release.action, SubscriptionAction::Unsubscribe);
        assert_eq!(release.symbols.quotes, BTreeSet::from([old]));
        state.pending = Some(release);
        state.handle_response(
            "iex",
            SubscriptionResponse::Confirmed(StockSubscriptions::default()),
        );
        assert_eq!(
            serde_json::to_value(state.next_request()).unwrap(),
            subscribe_quotes(&["SPY"])
        );
    }

    #[rstest]
    fn option_trade_retry_uses_latest_demand_without_new_quotes() {
        let [old, new] = ["SPY270115C00650000", "SPY270115C00655000"].map(Symbol::from);
        let mut desired = StockSubscriptions::default();
        desired.change(StockChannel::Quotes, [old], true);
        desired.change(StockChannel::Trades, [old, new], true);
        let mut state = FeedSubscriptions::default();
        state.set_desired(desired.clone());
        state.pending = state.next_request();
        desired.change(StockChannel::Trades, [old], false);
        desired.change(StockChannel::Quotes, [new], true);
        state.set_desired(desired);
        state.handle_response("indicative", SubscriptionResponse::Rejected { code: 405 });
        let retry = state.next_request().unwrap();
        assert_eq!(
            serde_json::to_value(&retry).unwrap(),
            json!({"action":"subscribe","trades":[new]})
        );
        state.pending = Some(retry);
        let mut confirmed = StockSubscriptions::default();
        confirmed.change(StockChannel::Trades, [new], true);
        state.handle_response("indicative", SubscriptionResponse::Confirmed(confirmed));
        assert_eq!(
            state.next_request().unwrap().symbols.quotes,
            BTreeSet::from([new])
        );
    }

    #[tokio::test]
    async fn option_limit_isolates_trades_and_restores_confirmed_demand_first() {
        let format = WireFormat::MsgPack;
        let old = "SPY270115C00650000";
        let new = "SPY270115C00655000";
        tokio::time::timeout(Duration::from_secs(15), async {
            let (mut fixture, mut socket) = MarketFixture::start(format, "opra").await;
            fixture.subscriptions.send_modify(|s| {
                s.change(StockChannel::Quotes, [old.into()], true);
            });
            fixture.confirm_quotes(&mut socket, format, old).await;
            fixture.subscriptions.send_modify(|s| {
                s.change(StockChannel::Quotes, [new.into()], true);
                s.change(StockChannel::Trades, [new.into()], true);
            });
            let mixed = json!({"action":"subscribe","quotes":[new],"trades":[new]});
            assert_eq!(receive_market(&mut socket, format).await, mixed);
            let rejection = json!([{"T":"error","code":405,"msg":"symbol limit exceeded"}]);
            send_market(&mut socket, format, rejection).await;
            let trades = json!({"action":"subscribe","trades":[new]});
            assert_eq!(receive_market(&mut socket, format).await, trades);
            fixture.subscriptions.send_modify(|s| {
                s.change(StockChannel::Quotes, [old.into()], false);
            });
            let confirmed = json!([{"T":"subscription","quotes":[old],"trades":[new]}]);
            send_market(&mut socket, format, confirmed).await;
            assert_eq!(
                receive_market(&mut socket, format).await,
                json!({"action":"unsubscribe","quotes":[old]})
            );
            let trades_only = json!([{"T":"subscription","quotes":[],"trades":[new]}]);
            send_market(&mut socket, format, trades_only.clone()).await;
            assert_eq!(
                receive_market(&mut socket, format).await,
                subscribe_quotes(&[new])
            );

            // Lose the retry acknowledgement and restore the healthy trade stream first
            drop(socket);
            let mut socket = accept_market(&fixture.listener, format).await;
            assert_eq!(receive_market(&mut socket, format).await, trades);
            send_market(&mut socket, format, trades_only).await;
            assert_eq!(
                receive_market(&mut socket, format).await,
                subscribe_quotes(&[new])
            );
            let restored = json!([{"T":"subscription","quotes":[new],"trades":[new]}]);
            send_market(&mut socket, format, restored).await;
            send_market(&mut socket, format, quote_update(new)).await;
            expect_quote(&mut fixture.events, new).await;
            fixture.stop().await;
        })
        .await
        .expect("Option subscriptions did not recover after a symbol limit rejection");
    }

    #[rstest]
    #[case::rotation(WireFormat::Json, "iex", "AAPL", "SPY")]
    #[case::trade_retry(
        WireFormat::MsgPack,
        "opra",
        "SPY270115C00650000",
        "SPY270115C00655000"
    )]
    #[tokio::test]
    async fn response_before_watch_notification_uses_latest_demand(
        #[case] format: WireFormat,
        #[case] feed: &'static str,
        #[case] old: &str,
        #[case] new: &str,
    ) {
        let (stream, mut socket, _listener) = MarketFixture::connect(format, feed).await;
        let mut state = FeedSubscriptions::default();
        state
            .desired
            .change(StockChannel::Quotes, [old.into()], true);
        let (channel, response, expected) = match format {
            WireFormat::Json => {
                state
                    .confirmed
                    .change(StockChannel::Quotes, ["MSFT".into()], true);
                (
                    StockChannel::Quotes,
                    SubscriptionResponse::Confirmed(StockSubscriptions::default()),
                    subscribe_quotes(&[new]),
                )
            }
            WireFormat::MsgPack => {
                state
                    .desired
                    .change(StockChannel::Trades, [old.into()], true);
                (
                    StockChannel::Trades,
                    SubscriptionResponse::Rejected { code: 405 },
                    json!({"action":"subscribe","trades":[new]}),
                )
            }
        };
        let (tx, mut rx) = watch::channel(state.desired.clone());
        state.pending = state.next_request();

        // Both inputs are ready, but the session handles the broker response first.
        tx.send_modify(|s| {
            s.change(channel, [old.into()], false);
            s.change(channel, [new.into()], true);
        });
        state.handle_response(feed, response);
        stream.synchronize(&mut state, &mut rx).await.unwrap();
        let request =
            tokio::time::timeout(Duration::from_secs(5), receive_market(&mut socket, format))
                .await
                .unwrap();
        assert_eq!(request, expected);
        assert!(!rx.has_changed().unwrap());
        stream.session.disconnect().await;
    }

    struct MarketFixture {
        session: Arc<Session>,
        listener: TcpListener,
        subscriptions: watch::Sender<StockSubscriptions>,
        events: mpsc::UnboundedReceiver<DataEvent>,
        cancel: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    impl MarketFixture {
        async fn connect(
            format: WireFormat,
            feed: &'static str,
        ) -> (StockStream, WebSocketStream<TcpStream>, TcpListener) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let credential = AlpacaCredentials::resolve(
                AlpacaEnvironment::Paper,
                Some(&"fixture-key".into()),
                Some(&"fixture-secret".into()),
            )
            .unwrap();
            let sockets = SocketControlFactory::new(*ALPACA_CLIENT_ID, Some(*ALPACA));
            let (stream, socket) = tokio::join!(
                StockStream::connect_with_format(&sockets, url, feed, credential, None, format),
                accept_market(&listener, format),
            );
            (stream.unwrap(), socket, listener)
        }

        async fn start(
            format: WireFormat,
            feed: &'static str,
        ) -> (Self, WebSocketStream<TcpStream>) {
            let (stream, socket, listener) = Self::connect(format, feed).await;
            let (subscriptions, desired) = watch::channel(StockSubscriptions::default());
            let (data_tx, events) = mpsc::unbounded_channel();
            let cancel = CancellationToken::new();
            let session = stream.session.clone();
            let task = tokio::spawn(stream.run(
                desired,
                data_tx.into(),
                cancel.clone(),
                Arc::default(),
                false,
            ));
            (
                Self {
                    session,
                    listener,
                    subscriptions,
                    events,
                    cancel,
                    task,
                },
                socket,
            )
        }

        async fn confirm_quotes(
            &mut self,
            peer: &mut WebSocketStream<TcpStream>,
            format: WireFormat,
            symbol: &str,
        ) {
            assert_eq!(
                receive_market(peer, format).await,
                subscribe_quotes(&[symbol])
            );
            send_market(peer, format, quote_subscriptions(&[symbol])).await;
            send_market(peer, format, quote_update(symbol)).await;
            expect_quote(&mut self.events, symbol).await;
        }

        async fn stop(self) {
            self.cancel.cancel();
            self.task.await.unwrap();
        }
    }

    async fn elapse(seconds: u64) {
        tokio::time::pause();
        sleep(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    }

    #[tokio::test]
    async fn pongs_keep_a_quiet_market_connected() {
        let (fixture, mut socket) = MarketFixture::start(WireFormat::Json, "iex").await;
        let epoch = fixture.session.socket.connection_epoch();

        for _ in 0..4 {
            elapse(31).await;
            let ping = tokio::time::timeout(Duration::from_secs(2), socket.next())
                .await
                .expect("Expected a heartbeat after 30 seconds")
                .unwrap()
                .unwrap();
            assert_eq!(ping, Message::Ping(Vec::new().into()));

            // Flush tungstenite's automatic Pong without sending any market data
            socket.flush().await.unwrap();
            assert!(fixture.session.is_ready_for(epoch));
        }
        fixture.stop().await;
    }

    #[rstest]
    #[case::stock(WireFormat::Json, "sip", "SPY")]
    #[case::overnight(WireFormat::Json, "boats", "SPY")]
    #[case::option(WireFormat::MsgPack, "opra", "SPY270115C00650000")]
    #[tokio::test]
    async fn silent_market_reconnects_and_restores_quotes(
        #[case] format: WireFormat,
        #[case] feed: &'static str,
        #[case] symbol: &str,
    ) {
        tokio::time::timeout(Duration::from_secs(105), async {
            let (tx, mut states) = mpsc::unbounded_channel();
            set_system_event_sender(tx);
            let (mut fixture, mut socket) = MarketFixture::start(format, feed).await;
            let epoch = fixture.session.socket.connection_epoch();
            fixture.subscriptions.send_modify(|desired| {
                desired.change(StockChannel::Quotes, [Symbol::from(symbol)], true);
            });
            fixture.confirm_quotes(&mut socket, format, symbol).await;

            // Leave TCP open without reading Pings or sending any frames
            elapse(89).await;
            assert!(fixture.session.is_ready_for(epoch));
            elapse(2).await;
            assert!(!fixture.session.is_ready());
            let mut replacement = accept_market(&fixture.listener, format).await;
            fixture
                .confirm_quotes(&mut replacement, format, symbol)
                .await;
            assert!(fixture.session.is_ready_for(epoch + 1));
            fixture.stop().await;

            for state in [
                SocketState::Connected,
                SocketState::Disconnected,
                SocketState::Connected,
            ] {
                let SystemEvent::SocketState(change) = states.try_recv().unwrap();
                assert_eq!(change.endpoint, format!("alpaca-{feed}-data-streams"));
                assert_eq!(change.state, state);
            }
            assert!(states.try_recv().is_err());
        })
        .await
        .expect("Market did not recover from a silent peer");
    }

    #[rstest]
    #[case::sip(WireFormat::Json, "sip", "SPY")]
    #[case::opra(WireFormat::MsgPack, "opra", "SPY270115C00650000")]
    #[tokio::test]
    async fn restores_quotes_after_transient_reauthentication_error(
        #[case] format: WireFormat,
        #[case] feed: &'static str,
        #[case] symbol: &str,
        #[values(406, 500)] code: u16,
    ) {
        tokio::time::timeout(Duration::from_secs(8), async {
            let (mut fixture, mut socket) = MarketFixture::start(format, feed).await;
            fixture.subscriptions.send_modify(|desired| {
                desired.change(StockChannel::Quotes, [Symbol::from(symbol)], true);
            });
            fixture.confirm_quotes(&mut socket, format, symbol).await;
            drop(socket);

            // Keep the rejecting socket open so only the protocol error triggers recovery.
            let mut rejected = accept_market_socket(&fixture.listener, format).await;
            reject_market_auth(&mut rejected, format, json!(code)).await;

            let mut replacement = accept_market_socket(&fixture.listener, format).await;
            assert!(!fixture.session.is_ready());
            authenticate_market(&mut replacement, format).await;
            fixture
                .confirm_quotes(&mut replacement, format, symbol)
                .await;
            assert!(fixture.session.is_ready());
            fixture.stop().await;
        })
        .await
        .expect("Market stream did not recover from a temporary authentication error");
    }

    #[rstest]
    #[tokio::test]
    async fn reauthentication_reports_permanent_rejection(#[values(402, 409)] code: u16) {
        tokio::time::timeout(Duration::from_secs(8), async {
            let format = WireFormat::Json;
            let (fixture, socket) = MarketFixture::start(format, "sip").await;
            drop(socket);
            let mut rejected = accept_market_socket(&fixture.listener, format).await;
            reject_market_auth(&mut rejected, format, json!(code)).await;
            fixture.task.await.unwrap();
            let error = fixture.session.check_ready().unwrap_err();
            assert!(error.to_string().contains(&format!("code {code}")));
        })
        .await
        .expect("Market stream did not report authentication rejection");
    }

    fn subscribe_quotes(quotes: &[&str]) -> Value {
        json!({"action": "subscribe", "quotes": quotes})
    }

    fn quote_subscriptions(quotes: &[&str]) -> Value {
        json!([{"T": "subscription", "quotes": quotes, "trades": []}])
    }

    fn quote_update(symbol: &str) -> Value {
        json!([{
            "T": "q", "S": symbol, "t": "2026-11-23T20:59:59.123456789Z",
            "bp": 12.5, "ap": 12.75, "bs": 1, "as": 2
        }])
    }

    async fn expect_quote(events: &mut mpsc::UnboundedReceiver<DataEvent>, symbol: &str) {
        let Some(DataEvent::Data(Data::Quote(tick))) = events.recv().await else {
            panic!("Expected a quote for {symbol}");
        };
        assert_eq!(tick.instrument_id, instrument_id(symbol).unwrap());
    }

    async fn accept_market(
        listener: &TcpListener,
        format: WireFormat,
    ) -> WebSocketStream<TcpStream> {
        let mut socket = accept_market_socket(listener, format).await;
        authenticate_market(&mut socket, format).await;
        socket
    }

    async fn accept_market_socket(
        listener: &TcpListener,
        format: WireFormat,
    ) -> WebSocketStream<TcpStream> {
        accept_hdr_async(
            listener.accept().await.unwrap().0,
            |req: &Request, resp: Response| {
                assert!(!req.headers().contains_key("user-agent"));
                if matches!(format, WireFormat::MsgPack) {
                    assert_eq!(req.headers()["content-type"], "application/msgpack");
                }
                Ok(resp)
            },
        )
        .await
        .unwrap()
    }

    async fn authenticate_market(socket: &mut WebSocketStream<TcpStream>, format: WireFormat) {
        let auth = receive_market(socket, format).await;
        assert_eq!(auth["action"], "auth");
        send_market(
            socket,
            format,
            json!([{"T": "success", "msg": "authenticated"}]),
        )
        .await;
    }

    async fn reject_market_auth(
        socket: &mut WebSocketStream<TcpStream>,
        format: WireFormat,
        code: Value,
    ) {
        assert_eq!(receive_market(socket, format).await["action"], "auth");
        send_market(
            socket,
            format,
            json!([{"T":"error","code":code,"msg":"peer-canary"}]),
        )
        .await;
    }

    async fn receive_market(socket: &mut WebSocketStream<TcpStream>, format: WireFormat) -> Value {
        let message = socket.next().await.unwrap().unwrap();
        let bytes = &message.into_data();
        match format {
            WireFormat::Json => serde_json::from_slice(bytes).unwrap(),
            WireFormat::MsgPack => rmp_serde::from_slice(bytes).unwrap(),
        }
    }

    async fn send_market(
        socket: &mut WebSocketStream<TcpStream>,
        format: WireFormat,
        message: Value,
    ) {
        let frame = match format {
            WireFormat::Json => Message::Text(message.to_string().into()),
            WireFormat::MsgPack => {
                Message::Binary(rmp_serde::to_vec_named(&message).unwrap().into())
            }
        };
        socket.send(frame).await.unwrap();
    }

    #[rstest]
    #[case(WireFormat::Json, "sip")]
    #[case(WireFormat::MsgPack, "opra")]
    #[tokio::test]
    async fn authentication_diagnostics_exclude_peer_text(
        #[case] format: WireFormat,
        #[case] feed: &'static str,
        #[values(Some(402), Some(406), Some(500), None)] code: Option<u16>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/endpoint-canary", listener.local_addr().unwrap());
        let credentials = AlpacaCredentials::resolve(
            AlpacaEnvironment::Paper,
            Some(&"fixture-key".into()),
            Some(&"fixture-secret".into()),
        )
        .unwrap();
        let server = async {
            let mut socket = accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let code = code.map_or_else(|| json!("peer-canary"), |code| json!(code));
            reject_market_auth(&mut socket, format, code).await;
        };
        let sockets = SocketControlFactory::new(*ALPACA_CLIENT_ID, Some(*ALPACA));
        let (result, ()) = tokio::join!(
            StockStream::connect_with_format(&sockets, url, feed, credentials, None, format),
            server
        );
        let error = result.unwrap_err();
        let diagnostic = format!("{error:#} {error:?}");
        assert!(diagnostic.contains(feed));
        let expected = code.map_or_else(
            || "authentication response".to_string(),
            |code| format!("code {code}"),
        );
        assert!(diagnostic.contains(&expected));
        assert!(!diagnostic.contains("canary"));
    }
}
