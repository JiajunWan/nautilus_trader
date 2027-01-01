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

//! Native Alpaca equity and options data client.

mod definitions;
#[cfg(test)]
mod tests;

use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, ensure};
use definitions::{DefinitionRefresh, DefinitionStore, RefreshScope};
use futures_util::{StreamExt, stream};
use jiff::Timestamp;
use nautilus_common::{
    clients::{DataClient, execute_bar_subscriptions, execute_instrument_subscriptions},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BarsResponse, DataRequestFailed, DataResponse, InstrumentResponse, InstrumentsResponse,
            QuotesResponse, RequestBars, RequestInstrument, RequestInstruments, RequestQuotes,
            RequestTrades, SubscribeBars, SubscribeIndexPrices, SubscribeInstrument,
            SubscribeInstrumentStatus, SubscribeInstruments, SubscribeQuotes, SubscribeTrades,
            TradesResponse, UnsubscribeBars, UnsubscribeIndexPrices, UnsubscribeInstrument,
            UnsubscribeInstrumentStatus, UnsubscribeInstruments, UnsubscribeQuotes,
            UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    Params, UUID4, datetime::datetime_to_unix_nanos, string::secret::SecretString,
    time::get_atomic_clock_realtime,
};
use nautilus_live::{SocketControlFactory, task::TaskGroup};
use nautilus_model::{
    data::{BarType, TradeTick},
    enums::PriceType,
    identifiers::{ClientId, InstrumentId, Symbol, Venue},
    instruments::Instrument,
};
use tokio::sync::{Notify, watch};

use crate::{
    common::{
        ALPACA,
        enums::AlpacaStockFeed,
        session::{Session, wait_ready},
    },
    config::AlpacaDataClientConfig,
    http::{AlpacaHttpClient, DATA_CLIENT_STOPPED},
    market_data::{
        HistoricalOptionTrade, History, HistoryKind, HistoryRequest, INDEX_PRICE_PRECISION,
        OPTION_PRICE_PRECISION, STOCK_PRICE_PRECISION, StockBar, StockQuote, StockTrade,
        historical_bar_open, history_start, quote_has_two_sides, stock_history, symbol_history,
        timeframe,
    },
    market_stream::{
        StockChannel, StockStream, StockSubscriptions, WireFormat, index_bar_type, live_bar_type,
    },
    option_provider::{collect_option_chain, is_option_symbol},
    option_spread,
    provider::{index_instrument, load_equities, load_instrument},
};

const MAX_HISTORY_REQUESTS: usize = 4;

/// Native Alpaca quotes, trades, bars, trading status and instrument definitions.
#[derive(Debug)]
pub struct AlpacaDataClient {
    client_id: ClientId,
    config: AlpacaDataClientConfig,
    ws_origin: SecretString,
    trading: AlpacaHttpClient,
    market: AlpacaHttpClient,
    sender: EventSender<DataEvent>,
    tasks: TaskGroup,
    definitions: Arc<Mutex<DefinitionStore>>,
    configured: RefreshScope,
    socket_factory: SocketControlFactory,
    sessions: Vec<Arc<Session>>,
    subscriptions: watch::Sender<StockSubscriptions>,
    option_subscriptions: watch::Sender<StockSubscriptions>,
    index_subscriptions: watch::Sender<StockSubscriptions>,
}

impl AlpacaDataClient {
    /// Constructs an Alpaca market data client.
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoints, credentials, or HTTP transport cannot be configured.
    pub fn new(client_id: ClientId, config: &AlpacaDataClientConfig) -> anyhow::Result<Self> {
        let ws_origin = config.market_ws_origin()?;
        let trading = AlpacaHttpClient::for_trading_data(config)?;
        let market = AlpacaHttpClient::for_market_data(config)?;
        Ok(Self {
            client_id,
            config: config.clone(),
            ws_origin: ws_origin.as_str().trim_end_matches('/').into(),
            trading,
            market,
            sender: get_data_event_sender(),
            tasks: TaskGroup::new(),
            definitions: Arc::default(),
            configured: RefreshScope::configured(config)?,
            socket_factory: SocketControlFactory::new(client_id, Some(*ALPACA)),
            sessions: Vec::new(),
            subscriptions: watch::channel(StockSubscriptions::default()).0,
            option_subscriptions: watch::channel(StockSubscriptions::default()).0,
            index_subscriptions: watch::channel(StockSubscriptions::default()).0,
        })
    }

    fn check_subscription_state(&self, subscribe: bool) -> anyhow::Result<()> {
        ensure!(
            !subscribe || (self.tasks.is_open() && !self.sessions.is_empty()),
            "Alpaca market data client has not connected",
        );
        Ok(())
    }

    fn change_index_prices(&self, ids: &[InstrumentId], subscribe: bool) -> anyhow::Result<()> {
        self.check_subscription_state(subscribe)?;
        let mut symbols = Vec::with_capacity(ids.len());

        let result = execute_instrument_subscriptions(ids, |id| {
            ensure!(
                self.configured.indices.contains(&id),
                "Configure {} in index_symbols to receive Alpaca index prices",
                id.symbol,
            );
            symbols.push(id.symbol);
            Ok(())
        });

        update_feed(
            &self.index_subscriptions,
            StockChannel::Values,
            symbols,
            subscribe,
        );
        result
    }

    fn change_bar_subscriptions(
        &self,
        bar_types: &[BarType],
        subscribe: bool,
    ) -> anyhow::Result<()> {
        self.check_subscription_state(subscribe)?;
        let mut symbols = Vec::with_capacity(bar_types.len());
        let mut indices = Vec::new();

        let result = execute_bar_subscriptions(bar_types, |bar_type| {
            let id = bar_type.instrument_id();
            let index = self.configured.indices.contains(&id);
            let expected = if index {
                index_bar_type(id)
            } else {
                live_bar_type(id)
            };
            ensure!(
                bar_type == expected,
                "Alpaca live bars require {expected}, received {bar_type}"
            );
            if index {
                indices.push(id.symbol);
                return Ok(());
            }

            validate_instruments(&[id])?;
            ensure!(
                !option_spread::is_spread(id) && !is_option_symbol(id.symbol.as_str()),
                "Alpaca live bars require an equity or configured index: {id}",
            );
            symbols.push(id.symbol);
            Ok(())
        });

        update_feed(&self.subscriptions, StockChannel::Bars, symbols, subscribe);
        update_feed(
            &self.index_subscriptions,
            StockChannel::Bars,
            indices,
            subscribe,
        );
        result
    }

    fn validate_non_indices(&self, ids: &[InstrumentId]) -> anyhow::Result<()> {
        for id in ids {
            ensure!(
                !self.configured.indices.contains(id),
                "Use index prices or INDEX bars for {id}"
            );
        }

        Ok(())
    }

    fn change_subscription(
        &self,
        channel: StockChannel,
        ids: &[InstrumentId],
        subscribe: bool,
    ) -> anyhow::Result<()> {
        self.check_subscription_state(subscribe)?;
        let mut stocks = Vec::new();
        let mut options = Vec::new();

        let result = execute_instrument_subscriptions(ids, |id| {
            validate_instruments(&[id])?;
            self.validate_non_indices(&[id])?;
            ensure!(
                !option_spread::is_spread(id),
                "Alpaca spread quotes must be constructed from the leg quotes",
            );

            if !is_option_symbol(id.symbol.as_str()) {
                stocks.push(id.symbol);
                return Ok(());
            }

            ensure!(
                matches!(channel, StockChannel::Quotes | StockChannel::Trades),
                "Alpaca option streams provide quotes and trades"
            );
            ensure!(
                !subscribe || self.config.option_feed.is_some(),
                "Configure an Alpaca option feed to subscribe to option data",
            );
            options.push(id.symbol);
            Ok(())
        });

        update_feed(&self.subscriptions, channel, stocks, subscribe);
        update_feed(&self.option_subscriptions, channel, options, subscribe);
        result
    }

    async fn wait_connected(&self) -> anyhow::Result<()> {
        wait_ready(|| {
            self.sessions
                .iter()
                .try_fold(true, |ready, s| Ok(s.check_ready()? && ready))
        })
        .await
    }

    fn refresh(&self) -> DefinitionRefresh {
        DefinitionRefresh {
            book: self.definitions.clone(),
            http: self.trading.clone(),
            sender: self.sender.clone(),
            cancel: self.tasks.cancellation_token(),
        }
    }

    fn deliver_subscription(&self, scope: RefreshScope) -> anyhow::Result<()> {
        let refresh = self.refresh();
        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                () = refresh.cancel.cancelled() => {},
                result = refresh.fetch(scope, true) => {
                    if let Err(e) = result { log::error!("Subscribing to Alpaca definitions: {e:#}"); }
                }
            }
        })?;
        Ok(())
    }

    fn spawn_request<F>(
        &self,
        request_id: UUID4,
        http: &AlpacaHttpClient,
        request: impl FnOnce(AlpacaHttpClient) -> F,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = anyhow::Result<DataResponse>> + Send + 'static,
    {
        let mut state = self.definitions.lock().unwrap();
        ensure!(
            !state.pending_requests.contains_key(&request_id),
            "Duplicate Alpaca data request ID: {request_id}"
        );
        let tasks = self.tasks.spawner()?;
        let cancel = tasks.cancellation_token();
        let (http, pages) = http.for_request(cancel.clone());
        let fut = request(http);
        let book = self.definitions.clone();
        let sender = self.sender.clone();
        tasks.spawn(async move {
            let mut result = fut.await;
            let mut book = book.lock().unwrap();
            if book.pending_requests.swap_remove(&request_id).is_none() {
                return;
            }
            if cancel.is_cancelled() {
                result = result.and_then(|response| {
                    complete_rows_response(response, Some(anyhow::anyhow!(DATA_CLIENT_STOPPED)))
                });
            } else {
                let response = match &mut result {
                    Ok(response) => Some(response),
                    Err(e) => e.downcast_mut::<PartialResponse>().map(|p| &mut p.response),
                };
                if let Some(response) = response
                    && let Err(e) = book.apply_response(response, &sender)
                {
                    result = Err(e);
                }
            }
            send_request_result(&sender, request_id, result);
        })?;
        state.pending_requests.insert(request_id, pages);
        Ok(())
    }

    fn begin_shutdown(&self) {
        for session in &self.sessions {
            session.stop();
        }
        let mut state = self.definitions.lock().unwrap();
        self.tasks.begin_shutdown();
        // A collector with completed pages owns its cancellation response
        state.pending_requests.retain(|id, pages| {
            if pages.received() {
                return true;
            }
            send_request_result(&self.sender, *id, Err(anyhow::anyhow!(DATA_CLIENT_STOPPED)));
            false
        });
    }

    fn fail_remaining_requests(&self) {
        for (id, _) in self.definitions.lock().unwrap().pending_requests.drain(..) {
            send_request_result(&self.sender, id, Err(anyhow::anyhow!(DATA_CLIENT_STOPPED)));
        }
    }

    fn history(
        &self,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        limit: Option<NonZeroUsize>,
        params: Option<&Params>,
        timeframe: Option<String>,
    ) -> anyhow::Result<HistoryRequest> {
        let feeds = match params.and_then(|params| params.get_str("feed")) {
            Some("sip") => vec!["sip"],
            Some("iex") => vec!["iex"],
            Some("boats") => vec!["boats"],
            Some(feed) => anyhow::bail!("Unsupported Alpaca historical stock feed: {feed}"),
            None => {
                let mut feeds = vec![self.config.stock_feed.as_str()];
                // Overnight historical data is provided by BOATS, even when a
                // subscriber uses the derived Overnight real-time feed.
                if self.config.overnight_feed.is_some()
                    && timeframe.as_deref().is_none_or(|value| value == "1Min")
                {
                    feeds.push("boats");
                }
                feeds
            }
        };
        let limit = limit.map(NonZeroUsize::get);
        Ok(HistoryRequest {
            now: get_atomic_clock_realtime().get_time_ns(),
            start: history_start(start, end, limit)?,
            end,
            limit,
            timeframe,
            feeds,
        })
    }
}

impl Drop for AlpacaDataClient {
    fn drop(&mut self) {
        self.begin_shutdown();
        self.fail_remaining_requests();
    }
}

#[async_trait::async_trait(?Send)]
impl DataClient for AlpacaDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(*ALPACA)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.begin_shutdown();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.definitions.lock().unwrap().reset();
        self.subscriptions
            .send_replace(StockSubscriptions::default());
        self.option_subscriptions
            .send_replace(StockSubscriptions::default());
        self.index_subscriptions
            .send_replace(StockSubscriptions::default());
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn is_connected(&self) -> bool {
        self.tasks.is_open()
            && !self.sessions.is_empty()
            && self.sessions.iter().all(|session| session.is_ready())
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.tasks.is_open()
            && !self.sessions.is_empty()
            && self.sessions.iter().all(|s| s.is_open())
        {
            return self.wait_connected().await;
        }
        if !self.sessions.is_empty() || !self.tasks.is_open() {
            self.disconnect().await?;
            self.tasks.start_generation()?;
        }

        let refresh = self.refresh();
        let market = [
            self.subscriptions.subscribe(),
            self.option_subscriptions.subscribe(),
        ];
        refresh
            .fetch(refresh.scope(&self.configured, &market), false)
            .await?;

        let market_credentials = self.market.credentials().clone();
        let ws_origin = self.ws_origin.expose_secret();
        let proxy_url = self
            .config
            .proxy_url
            .as_ref()
            .map(SecretString::expose_secret);
        let feed = self.config.stock_feed;
        let mut feeds = vec![(
            feed.as_str(),
            feed.ws_path(),
            WireFormat::Json,
            &self.subscriptions,
        )];

        if let Some(feed) = self.config.overnight_feed {
            feeds.push((
                feed.as_str(),
                feed.ws_path(),
                WireFormat::Json,
                &self.subscriptions,
            ));
        }

        if let Some(feed) = self.config.option_feed {
            feeds.push((
                feed.as_str(),
                feed.ws_path(),
                WireFormat::MsgPack,
                &self.option_subscriptions,
            ));
        }

        if !self.configured.indices.is_empty() {
            feeds.push((
                "indices",
                "/v1beta1/indices",
                WireFormat::Json,
                &self.index_subscriptions,
            ));
        }

        let mut streams: Vec<(StockStream, _)> = Vec::new();

        for (name, path, format, subscriptions) in feeds {
            let url = format!("{ws_origin}{path}");
            let credential = market_credentials.clone();

            let connected = StockStream::connect_with_format(
                &self.socket_factory,
                url,
                name,
                credential,
                proxy_url,
                format,
            )
            .await;

            match connected {
                Ok(stream) => streams.push((stream, subscriptions.subscribe())),
                Err(e) => {
                    for (stream, _) in streams {
                        stream.session.disconnect().await;
                    }

                    return Err(e);
                }
            }
        }

        let sip_with_overnight =
            feed == AlpacaStockFeed::Sip && self.config.overnight_feed.is_some();
        let reconnect = Arc::new(Notify::new());

        for (stream, subscriptions) in streams {
            self.sessions.push(stream.session.clone());
            self.tasks.spawn(stream.run(
                subscriptions,
                self.sender.clone(),
                self.tasks.cancellation_token(),
                reconnect.clone(),
                sip_with_overnight,
            ))?;
        }
        let period = Duration::from_secs(
            self.config
                .update_instruments_interval_mins
                .saturating_mul(60),
        );
        self.tasks
            .spawn(refresh.run(self.configured.clone(), market, reconnect, period))?;
        if let Err(error) = self.wait_connected().await {
            self.disconnect().await?;
            return Err(error);
        }
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        for session in self.sessions.drain(..) {
            session.disconnect().await;
        }
        let result = self
            .tasks
            .finish_shutdown(Duration::from_secs(2), Duration::from_secs(2))
            .await;
        self.fail_remaining_requests();
        result?;
        Ok(())
    }

    fn subscribe_instruments(&mut self, _cmd: SubscribeInstruments) -> anyhow::Result<()> {
        ensure!(self.tasks.is_open(), "Alpaca data client is stopped");
        let mut book = self.definitions.lock().unwrap();
        if std::mem::replace(&mut book.subscriptions.all_equities, true) {
            return Ok(());
        }
        drop(book);
        self.deliver_subscription(RefreshScope {
            all_equities: true,
            indices: self.configured.indices.clone(),
            ..RefreshScope::default()
        })
    }

    fn subscribe_instrument(&mut self, cmd: SubscribeInstrument) -> anyhow::Result<()> {
        validate_instruments(&cmd.instrument_ids)?;
        ensure!(self.tasks.is_open(), "Alpaca data client is stopped");
        let mut scope = RefreshScope::default();
        let mut book = self.definitions.lock().unwrap();
        for id in cmd.instrument_ids {
            if book.subscriptions.ids.insert(id) && !book.deliver_current(id, &self.sender)? {
                if self.configured.indices.contains(&id) {
                    scope.indices.insert(id);
                } else {
                    scope.ids.insert(id);
                }
            }
        }
        drop(book);
        if !scope.ids.is_empty() || !scope.indices.is_empty() {
            self.deliver_subscription(scope)?;
        }
        Ok(())
    }

    fn unsubscribe_instrument(&mut self, cmd: &UnsubscribeInstrument) -> anyhow::Result<()> {
        let mut book = self.definitions.lock().unwrap();
        for id in &cmd.instrument_ids {
            book.subscriptions.ids.remove(id);
        }
        Ok(())
    }

    fn unsubscribe_instruments(&mut self, _cmd: &UnsubscribeInstruments) -> anyhow::Result<()> {
        self.definitions.lock().unwrap().subscriptions.all_equities = false;
        Ok(())
    }

    fn subscribe_instrument_status(
        &mut self,
        cmd: SubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.change_subscription(StockChannel::Statuses, &cmd.instrument_ids, true)
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.change_subscription(StockChannel::Quotes, &cmd.instrument_ids, true)
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        self.change_subscription(StockChannel::Trades, &cmd.instrument_ids, true)
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        self.change_index_prices(&cmd.instrument_ids, true)
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        self.change_index_prices(&cmd.instrument_ids, false)
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        self.change_bar_subscriptions(&cmd.bar_types, true)
    }

    fn unsubscribe_instrument_status(
        &mut self,
        cmd: &UnsubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.change_subscription(StockChannel::Statuses, &cmd.instrument_ids, false)
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        self.change_subscription(StockChannel::Quotes, &cmd.instrument_ids, false)
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        self.change_subscription(StockChannel::Trades, &cmd.instrument_ids, false)
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        self.change_bar_subscriptions(&cmd.bar_types, false)
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let client_id = request.client_id.unwrap_or(self.client_id);
        let indices = self.configured.indices.clone();
        self.spawn_request(request.request_id, &self.trading, |http| async move {
            let clock = get_atomic_clock_realtime();
            let ts_init = clock.get_time_ns();
            let (instruments, error) = match &request.params {
                Some(params) if params.contains_key("option_underlying") => {
                    let underlying = params
                        .get_str("option_underlying")
                        .context("Alpaca option_underlying must be a string")?;
                    let string_param = |key: &str| {
                        params
                            .get(key)
                            .map(|value| {
                                value
                                    .as_str()
                                    .with_context(|| format!("Alpaca {key} must be a string"))
                            })
                            .transpose()
                    };
                    let mut rows = Vec::new();
                    let error = collect_option_chain(
                        &mut rows,
                        &http,
                        underlying,
                        string_param("root_symbol")?,
                        string_param("expiration_date_gte")?,
                        string_param("expiration_date_lte")?,
                        ts_init,
                    )
                    .await
                    .err();
                    (rows, error)
                }
                _ => {
                    let mut rows = load_equities(&http, ts_init).await?;
                    rows.retain(|row| !indices.contains(&row.id()));

                    for id in indices {
                        rows.push(index_instrument(id, ts_init)?);
                    }

                    (rows, None)
                }
            };
            let response = InstrumentsResponse::new(
                request.request_id,
                client_id,
                *ALPACA,
                instruments,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                ts_init,
                request.params,
            );
            complete_rows_response(DataResponse::Instruments(response), error)
        })
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        validate_instruments(&[id])?;
        let index = self.configured.indices.contains(&id);
        let client_id = request.client_id.unwrap_or(self.client_id);
        self.spawn_request(request.request_id, &self.trading, |http| async move {
            let ts_init = get_atomic_clock_realtime().get_time_ns();
            let instrument = if index {
                index_instrument(id, ts_init)?
            } else {
                load_instrument(&http, id, ts_init).await?
            };

            Ok(DataResponse::Instrument(Box::new(InstrumentResponse::new(
                request.request_id,
                client_id,
                id,
                instrument,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                ts_init,
                request.params,
            ))))
        })
    }

    fn request_quotes(&self, request: RequestQuotes) -> anyhow::Result<()> {
        self.validate_non_indices(&request.instrument_ids)?;
        validate_history_instruments(&request.instrument_ids)?;
        ensure!(
            !request
                .instrument_ids
                .iter()
                .any(|id| is_option_symbol(id.symbol.as_str())),
            "Alpaca does not expose historical option quotes",
        );
        let spec = self.history(
            request.start,
            request.end,
            request.limit,
            request.params.as_ref(),
            None,
        )?;
        let client_id = request.client_id.unwrap_or(self.client_id);
        self.spawn_request(request.request_id, &self.market, |http| async move {
            let requests = request.instrument_ids.iter().copied().map(|id| {
                stock_history(
                    &http,
                    id,
                    HistoryKind::Quotes,
                    &spec,
                    StockQuote::event_time,
                    move |row| {
                        let quote = row.tick(id, STOCK_PRICE_PRECISION, None)?;
                        Ok(quote_has_two_sides(&quote).then_some(quote))
                    },
                    |quote| quote.ts_event,
                )
            });
            let (runs, error) = collect_history(spec.tick_fanout(), requests).await;
            let quotes = spec.merge(runs, |quote| (quote.ts_event, quote.instrument_id));

            let response = QuotesResponse::new(
                request.request_id,
                client_id,
                request.instrument_ids,
                quotes,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                get_atomic_clock_realtime().get_time_ns(),
                request.params,
            );
            complete_rows_response(DataResponse::Quotes(response), error)
        })
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        self.validate_non_indices(&request.instrument_ids)?;
        validate_history_instruments(&request.instrument_ids)?;
        validate_history_feed(&request.instrument_ids, request.params.as_ref())?;
        let spec = self.history(
            request.start,
            request.end,
            request.limit,
            request.params.as_ref(),
            None,
        )?;
        let client_id = request.client_id.unwrap_or(self.client_id);
        self.spawn_request(request.request_id, &self.market, |http| async move {
            let (trades, error) = trade_history(&http, &request.instrument_ids, &spec).await;

            let response = TradesResponse::new(
                request.request_id,
                client_id,
                request.instrument_ids,
                trades,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                get_atomic_clock_realtime().get_time_ns(),
                request.params,
            );
            complete_rows_response(DataResponse::Trades(response), error)
        })
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        let id = bar_type.instrument_id();
        validate_history_instruments(&[id])?;
        validate_history_feed(&[id], request.params.as_ref())?;
        let index = self.configured.indices.contains(&id);

        let timeframe = if index {
            ensure!(
                request
                    .params
                    .as_ref()
                    .is_none_or(|p| !p.contains_key("feed")),
                "Alpaca index bars do not support a feed override"
            );
            timeframe(bar_type, PriceType::Index)?
        } else {
            timeframe(bar_type, PriceType::Last)?
        };

        let start = datetime_to_unix_nanos(request.start);
        let end = datetime_to_unix_nanos(request.end);
        let mut spec = self.history(
            request.start,
            request.end,
            request.limit,
            request.params.as_ref(),
            Some(timeframe),
        )?;

        // Select by close, but include the first bar's open in the REST query
        let closed_by = end.unwrap_or(spec.now).min(spec.now);
        let first_close = datetime_to_unix_nanos(spec.start);
        spec.start = spec
            .start
            .map(|ts| historical_bar_open(ts, bar_type))
            .transpose()?;
        let client_id = request.client_id.unwrap_or(self.client_id);
        self.spawn_request(request.request_id, &self.market, |http| async move {
            let option = is_option_symbol(id.symbol.as_str());
            let precision = if index {
                INDEX_PRICE_PRECISION
            } else if option {
                OPTION_PRICE_PRECISION
            } else {
                STOCK_PRICE_PRECISION
            };
            let parse = |row: StockBar| {
                let bar = row.bar(bar_type, precision, None)?;
                let in_window =
                    first_close.is_none_or(|ts| bar.ts_init >= ts) && bar.ts_init <= closed_by;
                Ok(in_window.then_some(bar))
            };

            let (runs, error) = if option || index {
                let resource = if index { "indices" } else { "options" };
                let (bars, error) =
                    symbol_history(&http, resource, id, HistoryKind::Bars, &spec, parse).await;
                (vec![bars], error)
            } else {
                stock_history(
                    &http,
                    id,
                    HistoryKind::Bars,
                    &spec,
                    StockBar::event_time,
                    parse,
                    |bar| bar.ts_event,
                )
                .await
            };

            let bars = spec.merge(runs, |bar| bar.ts_event);

            let response = BarsResponse::new(
                request.request_id,
                client_id,
                bar_type,
                bars,
                start,
                end,
                get_atomic_clock_realtime().get_time_ns(),
                request.params,
            );
            complete_rows_response(DataResponse::Bars(response), error)
        })
    }
}

fn send_request_result(
    sender: &EventSender<DataEvent>,
    request_id: UUID4,
    result: anyhow::Result<DataResponse>,
) {
    let event = match result {
        Ok(response) => DataEvent::Response(response),
        Err(e) => {
            let (reason, response) = match e.downcast::<PartialResponse>() {
                Ok(partial) => (format!("{:#}", partial.source), Some(partial.response)),
                Err(e) => (format!("{e:#}"), None),
            };

            DataEvent::RequestFailed(DataRequestFailed {
                request_id,
                reason,
                response,
            })
        }
    };

    if let Err(e) = sender.send(event) {
        log::error!("Sending Alpaca data response {request_id}: {e}");
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{source:#}")]
struct PartialResponse {
    source: anyhow::Error,
    response: DataResponse,
}

fn complete_rows_response(
    response: DataResponse,
    error: Option<anyhow::Error>,
) -> anyhow::Result<DataResponse> {
    match error {
        Some(source) if response.record_count().is_some_and(|count| count > 0) => {
            Err(PartialResponse { source, response }.into())
        }
        Some(e) => Err(e),
        None => Ok(response),
    }
}

// Publish the accepted subset once per feed even when other members failed.
fn update_feed(
    sender: &watch::Sender<StockSubscriptions>,
    channel: StockChannel,
    symbols: Vec<Symbol>,
    subscribe: bool,
) {
    if !symbols.is_empty() {
        sender.send_if_modified(|s| s.change(channel, symbols, subscribe));
    }
}

fn validate_history_instruments(ids: &[InstrumentId]) -> anyhow::Result<()> {
    validate_instruments(ids)?;
    for id in ids {
        ensure!(
            !option_spread::is_spread(*id),
            "Request history for the individual Alpaca option spread legs: {id}",
        );
    }
    Ok(())
}

fn validate_history_feed(ids: &[InstrumentId], params: Option<&Params>) -> anyhow::Result<()> {
    ensure!(
        params.is_none_or(|params| params.get("feed").is_none())
            || !ids.iter().any(|id| is_option_symbol(id.symbol.as_str())),
        "Alpaca historical option trades and bars do not support a feed override",
    );
    Ok(())
}

fn validate_instruments(ids: &[InstrumentId]) -> anyhow::Result<()> {
    for id in ids {
        ensure!(
            id.venue == *ALPACA,
            "Instrument {id} is not routed to Alpaca"
        );
    }
    Ok(())
}

async fn trade_history(
    http: &AlpacaHttpClient,
    ids: &[InstrumentId],
    spec: &HistoryRequest,
) -> History<TradeTick> {
    let requests = ids.iter().copied().map(|id| async move {
        if is_option_symbol(id.symbol.as_str()) {
            let (trades, error) = symbol_history(
                http,
                "options",
                id,
                HistoryKind::Trades,
                spec,
                |row: HistoricalOptionTrade| row.tick(id, None).map(Some),
            )
            .await;
            (vec![trades], error)
        } else {
            stock_history(
                http,
                id,
                HistoryKind::Trades,
                spec,
                StockTrade::event_time,
                |row| row.tick(id, None).map(Some),
                |trade| trade.ts_event,
            )
            .await
        }
    });

    // Option contracts each use one REST endpoint regardless of the equity feeds
    let fanout = if ids.iter().all(|id| is_option_symbol(id.symbol.as_str())) {
        1
    } else {
        spec.tick_fanout()
    };
    let (runs, error) = collect_history(fanout, requests).await;
    let trades = spec.merge(runs, |trade| (trade.ts_event, trade.instrument_id));

    (trades, error)
}

async fn collect_history<T>(
    feeds_per_instrument: usize,
    requests: impl Iterator<Item = impl Future<Output = History<Vec<T>>>>,
) -> History<Vec<T>> {
    // Preserve source order for both equal timestamps and the first failure
    let mut first_error = None;
    let mut runs = Vec::new();
    let requests = stream::iter(requests).buffered(MAX_HISTORY_REQUESTS / feeds_per_instrument);
    tokio::pin!(requests);
    while let Some((rows, error)) = requests.next().await {
        first_error = first_error.or(error);
        runs.extend(rows);
    }

    (runs, first_error)
}
