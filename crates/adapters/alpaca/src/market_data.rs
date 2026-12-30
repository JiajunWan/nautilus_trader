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

//! Alpaca market data messages and historical paging.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, binary_heap::PeekMut},
    sync::LazyLock,
};

use anyhow::{Context, ensure};
use jiff::{Span, Timestamp, civil, tz::TimeZone};
use nautilus_core::{
    UnixNanos,
    datetime::{get_timezone, iso8601_to_unix_nanos},
};
use nautilus_model::{
    data::{
        Bar, BarType, IndexPriceUpdate, InstrumentStatus, QuoteTick, TradeTick,
        bar::{get_bar_interval, get_bar_interval_ns},
    },
    enums::{AggressorSide, BarAggregation, MarketStatusAction, PriceType},
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::value::RawValue;
use ustr::Ustr;

use crate::{
    http::{AlpacaHttpClient, PageTokens},
    provider::instrument_id,
};

// Market prices retain significant digits beyond the instrument's usual precision.
// Single-order price increments are validated separately in execution::orders.
pub(crate) const STOCK_PRICE_PRECISION: u32 = 4;
pub(crate) const OPTION_PRICE_PRECISION: u32 = 2;
pub(crate) const INDEX_PRICE_PRECISION: u32 = 2;

const MAX_PAGE: usize = 10_000;
const SIP_OVERNIGHT_LAUNCH: civil::DateTime = civil::datetime(2026, 12, 6, 20, 0, 0, 0);
static NEW_YORK: LazyLock<TimeZone> =
    LazyLock::new(|| get_timezone("America/New_York").expect("Bundled New York time zone"));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StockFeedRoute {
    All,
    Indices,
    Sip,
    Overnight,
}

impl StockFeedRoute {
    pub(super) fn for_feed(feed: &str, sip_with_overnight: bool) -> Self {
        match (sip_with_overnight, feed) {
            (_, "indices") => Self::Indices,
            (true, "sip") => Self::Sip,
            (true, "boats" | "overnight") => Self::Overnight,
            _ => Self::All,
        }
    }

    pub(super) fn accepts(self, ts_event: UnixNanos) -> bool {
        if matches!(self, Self::All | Self::Indices) {
            return true;
        }

        let event_time = NEW_YORK.to_datetime(ts_event.into());

        // Preserve historical coverage before the first 23/5 session.
        if event_time < SIP_OVERNIGHT_LAUNCH {
            return true;
        }
        let selected = if event_time.hour() == 20 {
            Self::Overnight
        } else {
            Self::Sip
        };
        self == selected
    }
}

fn decimal<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
    let raw = <&RawValue>::deserialize(deserializer)?;
    let value = raw.get().trim_matches('"');
    Decimal::from_str_exact(value).map_err(serde::de::Error::custom)
}

fn bar_volume<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Decimal>, D::Error> {
    decimal(deserializer).map(Some)
}

fn price_decimal<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
    Ok(decimal(deserializer)?.normalize())
}

// REST rows get their symbol from the page. Stream rows carry it alongside the same fields.
// Derive both flat wire shapes so decimal() always sees the original JSON token.
macro_rules! stock_payload {
    ($payload:ident { $( $(#[$attr:meta])* $field:ident: $ty:ty, )* }) => {
        #[derive(Debug, Deserialize)]
        pub(crate) struct $payload {
            $( $(#[$attr])* $field: $ty, )*
        }

        impl $payload {
            pub(super) fn event_time(&self) -> anyhow::Result<UnixNanos> {
                iso8601_to_unix_nanos(&self.time)
            }

            pub(super) fn from_stream(
                raw: &str,
                known_id: Option<InstrumentId>,
            ) -> anyhow::Result<(InstrumentId, Self)> {
                #[derive(Deserialize)]
                struct Row<'a> {
                    #[serde(rename = "T")]
                    _kind: &'a str,
                    #[serde(rename = "S")]
                    symbol: Option<&'a str>,
                    #[serde(rename = "code")]
                    _code: Option<u16>,
                    #[serde(rename = "msg")]
                    _msg: Option<&'a str>,
                    $( $(#[$attr])* $field: $ty, )*
                }

                // A nonstandard layout has already supplied its header
                if let Some(id) = known_id {
                    return Ok((id, serde_json::from_str(raw)?));
                }

                let row: Row<'_> = serde_json::from_str(raw)?;
                let symbol = row.symbol.context("Missing symbol in Alpaca market message")?;
                Ok((instrument_id(symbol)?, Self { $( $field: row.$field, )* }))
            }
        }
    };
}

stock_payload! {
    StockStatus {
        #[serde(rename = "sc")]
        code: String,
        #[serde(rename = "sm")]
        message: Option<String>,
        #[serde(rename = "rc")]
        reason_code: Option<String>,
        #[serde(rename = "rm")]
        reason_message: Option<String>,
        #[serde(rename = "t")]
        time: String,
    }
}

impl StockStatus {
    pub(super) fn status(
        &self,
        id: InstrumentId,
        ts_init: Option<UnixNanos>,
    ) -> anyhow::Result<Option<InstrumentStatus>> {
        // CTA (2/3) and UTP (H/P/Q/T) have distinct lifecycle codes.
        let (action, is_trading, is_quoting) = match self.code.as_str() {
            "2" | "H" => (MarketStatusAction::Halt, false, None),
            "P" => (MarketStatusAction::Pause, false, None),
            "Q" => (MarketStatusAction::Quoting, false, Some(true)),
            "3" | "T" => (MarketStatusAction::Trading, true, None),
            _ => return Ok(None),
        };
        let ts_event = self.event_time()?;
        Ok(Some(InstrumentStatus::new(
            id,
            action,
            ts_event,
            ts_init.unwrap_or(ts_event),
            status_label(self.reason_code.as_deref(), self.reason_message.as_deref()),
            status_label(Some(&self.code), self.message.as_deref()),
            Some(is_trading),
            is_quoting,
            None,
        )))
    }
}

fn status_label(code: Option<&str>, message: Option<&str>) -> Option<Ustr> {
    match (
        code.unwrap_or_default().trim(),
        message.unwrap_or_default().trim(),
    ) {
        ("", "") => None,
        (value, "") | ("", value) => Some(Ustr::from(value)),
        (code, message) => Some(Ustr::from(&format!("{code}: {message}"))),
    }
}

stock_payload! {
    StockQuote {
        #[serde(rename = "bp", deserialize_with = "price_decimal")]
        bid: Decimal,
        #[serde(rename = "ap", deserialize_with = "price_decimal")]
        ask: Decimal,
        #[serde(rename = "bs", deserialize_with = "decimal")]
        bid_size: Decimal,
        #[serde(rename = "as", deserialize_with = "decimal")]
        ask_size: Decimal,
        #[serde(rename = "t")]
        time: String,
    }
}

pub(crate) fn quote_has_two_sides(quote: &QuoteTick) -> bool {
    quote.bid_price.is_positive()
        && quote.ask_price.is_positive()
        && quote.bid_size.is_positive()
        && quote.ask_size.is_positive()
}

pub(crate) fn quote_prices(
    bid: Decimal,
    ask: Decimal,
    minimum: u32,
) -> anyhow::Result<(Price, Price)> {
    let precision = bid.scale().max(ask.scale()).max(minimum) as u8;
    Ok((
        Price::from_decimal_dp(bid, precision)?,
        Price::from_decimal_dp(ask, precision)?,
    ))
}

impl StockQuote {
    pub(crate) fn tick(
        &self,
        id: InstrumentId,
        minimum: u32,
        ts_init: Option<UnixNanos>,
    ) -> anyhow::Result<QuoteTick> {
        let (bid, ask) = quote_prices(self.bid, self.ask, minimum)?;
        let size_precision = self.bid_size.scale().max(self.ask_size.scale()) as u8;
        let ts_event = self.event_time()?;
        QuoteTick::new_checked(
            id,
            bid,
            ask,
            Quantity::from_decimal_dp(self.bid_size, size_precision)?,
            Quantity::from_decimal_dp(self.ask_size, size_precision)?,
            ts_event,
            ts_init.unwrap_or(ts_event),
        )
    }
}

stock_payload! {
    StockTrade {
        #[serde(rename = "i")]
        id: u64,
        #[serde(rename = "x")]
        exchange: String,
        #[serde(rename = "p", deserialize_with = "price_decimal")]
        price: Decimal,
        #[serde(rename = "s", deserialize_with = "decimal")]
        size: Decimal,
        #[serde(rename = "t")]
        time: String,
    }
}

impl StockTrade {
    pub(crate) fn tick(
        &self,
        id: InstrumentId,
        ts_init: Option<UnixNanos>,
    ) -> anyhow::Result<TradeTick> {
        let ts_event = self.event_time()?;
        let trade_id = TradeId::new_checked(format!(
            "{:x}:{:x}:{}",
            ts_event.as_u64(),
            self.id,
            self.exchange,
        ))?;
        TradeTick::new_checked(
            id,
            Price::from_decimal_dp(
                self.price,
                self.price.scale().max(STOCK_PRICE_PRECISION) as u8,
            )?,
            Quantity::from_decimal(self.size)?,
            AggressorSide::NoAggressor,
            trade_id,
            ts_event,
            ts_init.unwrap_or(ts_event),
        )
    }
}

// OPRA messages carry no trade ID or sequence. Match the same trade across REST and
// the stream using their shared event fields. Identical messages share an identity.
pub(crate) fn option_trade_id(
    id: InstrumentId,
    ts_event: UnixNanos,
    price: Decimal,
    size: u64,
    exchange: &str,
    condition: &str,
) -> anyhow::Result<TradeId> {
    let symbol = id.symbol;
    let price = price.normalize();
    let key = format!("{symbol}:{ts_event}:{price}:{size}:{exchange}:{condition}");
    let digest = blake3::hash(key.as_bytes()).to_hex();
    Ok(TradeId::new_checked(&digest.as_str()[..32])?)
}

#[derive(Debug, Deserialize)]
pub(crate) struct HistoricalOptionTrade {
    #[serde(rename = "p", deserialize_with = "price_decimal")]
    price: Decimal,
    #[serde(rename = "s")]
    size: u64,
    #[serde(rename = "t")]
    time: String,
    #[serde(rename = "x")]
    exchange: String,
    #[serde(rename = "c")]
    condition: String,
}

impl HistoricalOptionTrade {
    pub(crate) fn tick(
        &self,
        id: InstrumentId,
        ts_init: Option<UnixNanos>,
    ) -> anyhow::Result<TradeTick> {
        let ts_event = iso8601_to_unix_nanos(&self.time)?;
        let price = self.price;
        TradeTick::new_checked(
            id,
            Price::from_decimal_dp(price, price.scale().max(OPTION_PRICE_PRECISION) as u8)?,
            Quantity::from_decimal_dp(Decimal::from(self.size), 0)?,
            AggressorSide::NoAggressor,
            option_trade_id(
                id,
                ts_event,
                price,
                self.size,
                &self.exchange,
                &self.condition,
            )?,
            ts_event,
            ts_init.unwrap_or(ts_event),
        )
    }
}

stock_payload! {
    IndexValue {
        #[serde(rename = "v", deserialize_with = "price_decimal")]
        value: Decimal,
        #[serde(rename = "t")]
        time: String,
    }
}

impl IndexValue {
    pub(crate) fn update(
        &self,
        id: InstrumentId,
        received: Option<UnixNanos>,
    ) -> anyhow::Result<IndexPriceUpdate> {
        let event = self.event_time()?;
        let price = Price::from_decimal_dp(
            self.value,
            self.value.scale().max(INDEX_PRICE_PRECISION) as u8,
        )?;
        Ok(IndexPriceUpdate::new(
            id,
            price,
            event,
            received.unwrap_or(event),
        ))
    }
}

stock_payload! {
    StockBar {
        #[serde(rename = "o", deserialize_with = "price_decimal")]
        open: Decimal,
        #[serde(rename = "h", deserialize_with = "price_decimal")]
        high: Decimal,
        #[serde(rename = "l", deserialize_with = "price_decimal")]
        low: Decimal,
        #[serde(rename = "c", deserialize_with = "price_decimal")]
        close: Decimal,
        #[serde(default, rename = "v", deserialize_with = "bar_volume")]
        volume: Option<Decimal>,
        #[serde(rename = "t")]
        time: String,
    }
}

impl StockBar {
    pub(crate) fn bar(
        &self,
        bar_type: BarType,
        minimum: u32,
        ts_init: Option<UnixNanos>,
    ) -> anyhow::Result<Bar> {
        let precision = self
            .open
            .scale()
            .max(self.high.scale())
            .max(self.low.scale())
            .max(self.close.scale())
            .max(minimum) as u8;
        let ts_event = self.event_time()?;
        let ts_init = match ts_init {
            Some(received) => received,
            None => historical_bar_close(ts_event, bar_type)?,
        };
        let volume = if bar_type.spec().price_type == PriceType::Index {
            Decimal::ZERO
        } else {
            self.volume.context("Missing Alpaca bar volume")?
        };

        Bar::new_checked(
            bar_type,
            Price::from_decimal_dp(self.open, precision)?,
            Price::from_decimal_dp(self.high, precision)?,
            Price::from_decimal_dp(self.low, precision)?,
            Price::from_decimal_dp(self.close, precision)?,
            Quantity::from_decimal(volume)?,
            ts_event,
            ts_init,
        )
    }
}

fn calendar_interval(bar_type: BarType) -> Option<Span> {
    let spec = bar_type.spec();
    let step = spec.step.get() as i64;
    match spec.aggregation {
        BarAggregation::Day => Some(Span::new().days(step)),
        BarAggregation::Week => Some(Span::new().weeks(step)),
        BarAggregation::Month => Some(Span::new().months(step)),
        _ => None,
    }
}

// Alpaca selects bars by open, while Nautilus requests their close (ts_init).
pub(crate) fn historical_bar_open(
    close: Timestamp,
    bar_type: BarType,
) -> anyhow::Result<Timestamp> {
    match calendar_interval(bar_type) {
        Some(span) => Ok(close
            .to_zoned(NEW_YORK.clone())
            .checked_sub(span)?
            .timestamp()),
        None => Ok(close.checked_sub(get_bar_interval(&bar_type))?),
    }
}

fn historical_bar_close(start: UnixNanos, bar_type: BarType) -> anyhow::Result<UnixNanos> {
    match calendar_interval(bar_type) {
        Some(span) => {
            let start = Timestamp::from(start).to_zoned(NEW_YORK.clone());
            Ok(start.checked_add(span)?.timestamp().into())
        }
        None => Ok(start + get_bar_interval_ns(&bar_type)),
    }
}

pub(crate) fn timeframe(bar_type: BarType, price: PriceType) -> anyhow::Result<String> {
    let spec = bar_type.spec();
    ensure!(
        bar_type.is_standard() && bar_type.is_externally_aggregated() && spec.price_type == price,
        "Alpaca only supplies standard external {price} bars: {bar_type}",
    );
    let step = spec.step.get();
    let unit = match spec.aggregation {
        BarAggregation::Minute if (1..=59).contains(&step) => "Min",
        BarAggregation::Hour if (1..=23).contains(&step) => "Hour",
        BarAggregation::Day if step == 1 => "Day",
        BarAggregation::Week if step == 1 => "Week",
        BarAggregation::Month if matches!(step, 1 | 2 | 3 | 4 | 6 | 12) => "Month",
        _ => anyhow::bail!("Unsupported Alpaca bar timeframe: {bar_type}"),
    };
    Ok(format!("{step}{unit}"))
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct HistoricalPage<T> {
    quotes: Option<T>,
    trades: Option<T>,
    bars: Option<T>,
    values: Option<T>,
    next_page_token: Option<String>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum HistoryKind {
    Quotes,
    Trades,
    Bars,
    Values,
}

impl HistoryKind {
    fn path(self) -> &'static str {
        match self {
            Self::Quotes => "quotes",
            Self::Trades => "trades",
            Self::Bars => "bars",
            Self::Values => "values",
        }
    }

    fn rows<T>(self, page: HistoricalPage<T>) -> (Option<T>, Option<String>) {
        let rows = match self {
            Self::Quotes => page.quotes,
            Self::Trades => page.trades,
            Self::Bars => page.bars,
            Self::Values => page.values,
        };
        (rows, page.next_page_token)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HistoryRequest {
    pub(crate) start: Option<String>,
    pub(crate) end: Option<String>,
    pub(crate) limit: Option<usize>,
    pub(crate) timeframe: Option<String>,
    pub(crate) feeds: Vec<&'static str>,
}

// A failed source can still supply usable rows from the same or earlier pages
pub(crate) type History<T> = (Vec<T>, Option<anyhow::Error>);

pub(crate) async fn historical<W: DeserializeOwned, T>(
    http: &AlpacaHttpClient,
    id: InstrumentId,
    kind: HistoryKind,
    spec: &HistoryRequest,
    feed: &'static str,
    event_time: impl Fn(&W) -> anyhow::Result<UnixNanos>,
    parse: impl Fn(W) -> anyhow::Result<Option<T>>,
) -> History<T> {
    let sip_with_overnight = spec.feeds.contains(&"sip") && spec.feeds.contains(&"boats");
    let route = StockFeedRoute::for_feed(feed, sip_with_overnight);
    let symbol: String =
        url::form_urlencoded::byte_serialize(id.symbol.as_str().as_bytes()).collect();
    let path = format!("/v2/stocks/{symbol}/{}", kind.path());
    history_pages(http, kind, spec, &path, ("feed", feed), |rows: Vec<W>| {
        rows.into_iter().map(|row| {
            if route != StockFeedRoute::All && !route.accepts(event_time(&row)?) {
                return Ok(None);
            }
            parse(row)
        })
    })
    .await
}

pub(crate) async fn symbol_history<W: DeserializeOwned, T>(
    http: &AlpacaHttpClient,
    resource: &str,
    id: InstrumentId,
    kind: HistoryKind,
    spec: &HistoryRequest,
    parse: impl Fn(W) -> anyhow::Result<Option<T>>,
) -> History<T> {
    let path = format!("/v1beta1/{resource}/{}", kind.path());
    let symbol = id.symbol.as_str();
    history_pages(
        http,
        kind,
        spec,
        &path,
        ("symbols", symbol),
        |mut rows: BTreeMap<String, Vec<W>>| {
            rows.remove(symbol)
                .unwrap_or_default()
                .into_iter()
                .map(&parse)
        },
    )
    .await
}

async fn history_pages<T, Page: DeserializeOwned, Rows>(
    http: &AlpacaHttpClient,
    kind: HistoryKind,
    spec: &HistoryRequest,
    path: &str,
    selector: (&str, &str),
    rows_for_symbol: impl Fn(Page) -> Rows,
) -> History<T>
where
    Rows: IntoIterator<Item = anyhow::Result<Option<T>>>,
{
    let mut data = Vec::new();
    let mut first_error = None;
    let mut token: Option<String> = None;
    let mut seen = PageTokens::default();
    let mut filtered = false;

    'pages: loop {
        let remaining = spec.limit.unwrap_or(usize::MAX).saturating_sub(data.len());

        if remaining == 0 {
            break;
        }

        // Read full pages after filtering rows to avoid small requests across inactive hours.
        let limit = if filtered {
            MAX_PAGE
        } else {
            remaining.min(MAX_PAGE)
        };
        let limit_string = limit.to_string();
        let mut query = vec![selector, ("limit", limit_string.as_str()), ("sort", "asc")];

        if let Some(start) = &spec.start {
            query.push(("start", start));
        }

        if let Some(end) = &spec.end {
            query.push(("end", end));
        }

        if let Some(timeframe) = &spec.timeframe {
            query.push(("timeframe", timeframe));
        }

        if let Some(token) = &token {
            if let Err(e) = seen.check(token, kind.path()) {
                first_error.get_or_insert(e);
                break;
            }
            query.push(("page_token", token));
        }

        let page: HistoricalPage<Page> = match http.get(path, &query).await {
            Ok(page) => page,
            Err(e) => {
                first_error.get_or_insert(e);
                break;
            }
        };

        let (rows, next_token) = kind.rows(page);

        for row in rows.into_iter().flat_map(&rows_for_symbol) {
            match row {
                Ok(Some(value)) => data.push(value),
                Ok(None) => filtered = true,
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }

            if spec.limit == Some(data.len()) {
                break 'pages;
            }
        }

        let Some(next_token) = next_token else {
            break;
        };
        token = Some(next_token);
    }

    let (key, value) = selector;
    let error = first_error
        .map(|e| e.context(format!("fetching Alpaca history at {path} ({key}={value})")));
    (data, error)
}

pub(crate) fn merge_history<T, K: Ord>(
    mut runs: Vec<Vec<T>>,
    limit: Option<usize>,
    key: impl Fn(&T) -> K,
) -> Vec<T> {
    runs.retain(|run| !run.is_empty());
    for run in &mut runs {
        if !run.is_sorted_by_key(&key) {
            run.sort_by_key(&key);
        }
    }
    if runs.len() <= 1 {
        let mut output = runs.pop().unwrap_or_default();
        output.truncate(limit.unwrap_or(output.len()));
        return output;
    }

    let total = runs.iter().map(Vec::len).sum::<usize>();
    let limit = limit.unwrap_or(total).min(total);
    let mut inputs: Vec<_> = runs
        .into_iter()
        .map(|run| run.into_iter().peekable())
        .collect();
    // The run index preserves ties in symbol/feed request order.
    let mut queue = BinaryHeap::from(
        inputs
            .iter_mut()
            .enumerate()
            .filter_map(|(index, run)| Some(Reverse((key(run.peek()?), index))))
            .collect::<Vec<_>>(),
    );
    let mut output = Vec::with_capacity(limit);
    while output.len() < limit {
        let Some(mut head) = queue.peek_mut() else {
            break;
        };
        let index = head.0.1;
        let input = &mut inputs[index];
        output.extend(input.next());
        if let Some(next) = input.peek() {
            *head = Reverse((key(next), index));
        } else {
            PeekMut::pop(head);
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use nautilus_model::identifiers::InstrumentId;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::sip_before_launch("sip", true, "2026-12-04T03:00:00Z")]
    #[case::boats_before_launch("boats", true, "2026-12-04T03:00:00Z")]
    #[case::sip_only_during_ats_hour("sip", false, "2026-12-07T01:00:00Z")]
    #[case::iex_with_overnight("iex", false, "2026-12-07T02:00:00Z")]
    #[case::boats_with_iex("boats", false, "2026-12-07T02:00:00Z")]
    #[case::derived_overnight("overnight", true, "2026-12-07T01:00:00Z")]
    fn accepts_events_in_legacy_and_selected_sessions(
        #[case] feed: &str,
        #[case] sip_with_overnight: bool,
        #[case] time: &str,
    ) {
        assert!(
            StockFeedRoute::for_feed(feed, sip_with_overnight)
                .accepts(iso8601_to_unix_nanos(time).unwrap())
        );
    }

    #[rstest]
    #[case(None)]
    #[case(Some(0))]
    #[case(Some(3))]
    #[case(Some(40))]
    fn historical_merge_preserves_stable_order_and_applies_global_limit(
        #[case] limit: Option<usize>,
    ) {
        let runs = vec![
            vec![(1, "AAA", 10), (4, "AAA", 11), (4, "AAA", 12)],
            Vec::new(),
            vec![(4, "BBB", 13), (1, "BBB", 14)],
            vec![(0, "AAA", 15), (4, "AAA", 16)],
        ];
        let key = |&(time, symbol, _): &(i32, &'static str, i32)| (time, symbol);
        let mut expected: Vec<_> = runs.iter().flatten().copied().collect();
        expected.sort_by_key(key);
        expected.truncate(limit.unwrap_or(expected.len()));
        assert_eq!(merge_history(runs, limit, key), expected);
    }

    #[rstest]
    #[case(
        "SPY.ALPACA-1-MINUTE-LAST-EXTERNAL",
        "2026-11-16T15:00:00Z",
        "2026-11-16T15:01:00Z"
    )]
    #[case(
        "SPY.ALPACA-1-DAY-LAST-EXTERNAL",
        "2026-03-08T05:00:00Z",
        "2026-03-09T04:00:00Z"
    )]
    #[case::fall_back(
        "SPY.ALPACA-1-DAY-LAST-EXTERNAL",
        "2026-11-01T04:00:00Z",
        "2026-11-02T05:00:00Z"
    )]
    #[case::week(
        "SPY.ALPACA-1-WEEK-LAST-EXTERNAL",
        "2026-03-02T05:00:00Z",
        "2026-03-09T04:00:00Z"
    )]
    #[case::quarter(
        "SPY.ALPACA-3-MONTH-LAST-EXTERNAL",
        "2026-10-01T04:00:00Z",
        "2027-01-01T05:00:00Z"
    )]
    #[case::intraday(
        "SPY.ALPACA-2-HOUR-LAST-EXTERNAL",
        "2026-03-08T06:00:00Z",
        "2026-03-08T08:00:00Z"
    )]
    fn historical_bar_open_and_close_round_trip(
        #[case] bar_type: &str,
        #[case] start: &str,
        #[case] end: &str,
    ) {
        let bar_type = BarType::from(bar_type);
        let start = iso8601_to_unix_nanos(start).unwrap();
        let end = iso8601_to_unix_nanos(end).unwrap();
        assert_eq!(historical_bar_close(start, bar_type).unwrap(), end);
        assert_eq!(
            historical_bar_open(end.into(), bar_type).unwrap(),
            Timestamp::from(start)
        );
    }

    #[rstest]
    #[case(STOCK_PRICE_PRECISION, "2.320000", "2.3200", "2.3500")]
    #[case(OPTION_PRICE_PRECISION, "2.320000", "2.32", "2.35")]
    #[case(OPTION_PRICE_PRECISION, "2.32150", "2.3215", "2.3500")]
    #[case(STOCK_PRICE_PRECISION, "2.321501", "2.321501", "2.350000")]
    fn bar_uses_one_lossless_precision_for_all_prices(
        #[case] minimum: u32,
        #[case] low: &str,
        #[case] expected_low: &str,
        #[case] expected_open: &str,
    ) {
        let symbol = if minimum == OPTION_PRICE_PRECISION {
            "SPY261214C00710000"
        } else {
            "SPY"
        };
        let bar_type = BarType::from(format!("{symbol}.ALPACA-1-MINUTE-LAST-EXTERNAL").as_str());
        let raw = format!(
            r#"{{"o":2.35,"h":2.40,"l":{low},"c":2.34,"v":10,"t":"2026-12-11T14:30:00Z"}}"#
        );
        let row: StockBar = serde_json::from_str(&raw).unwrap();
        let bar = row.bar(bar_type, minimum, None).unwrap();
        assert_eq!(bar.low.to_string(), expected_low);
        assert_eq!(bar.open.to_string(), expected_open);
        assert_eq!(bar.high.precision, bar.open.precision);
        assert_eq!(bar.close.precision, bar.open.precision);
    }

    #[rstest]
    fn decodes_the_documented_stock_trade_without_float_conversion() {
        // Alpaca real-time stock data trade schema example.
        let body = r#"{"T":"t","i":96921,"S":"AAPL","x":"D","p":126.55,"s":1,
                       "t":"2021-02-22T15:51:44.208Z","c":["@","I"],"z":"C"}"#;
        let trade: StockTrade = serde_json::from_str(body).unwrap();
        let tick = trade.tick(InstrumentId::from("AAPL.ALPACA"), None).unwrap();

        assert_eq!(tick.price, Price::from("126.5500"));
        assert_eq!(tick.size, Quantity::from(1));
        assert_eq!(tick.ts_event, UnixNanos::from(1_614_009_104_208_000_000));
    }

    #[rstest]
    #[case("SPY.ALPACA-1-MINUTE-LAST-EXTERNAL", Some("1Min"))]
    #[case("SPY.ALPACA-4-HOUR-LAST-EXTERNAL", Some("4Hour"))]
    #[case("SPY.ALPACA-1-MINUTE-LAST-INTERNAL", None)]
    #[case("SPY.ALPACA-5-MINUTE-LAST-EXTERNAL@1-MINUTE-EXTERNAL", None)]
    #[case("SPY.ALPACA-1-MINUTE-MARK-EXTERNAL", None)]
    #[case("SPY.ALPACA-1-MINUTE-INDEX-EXTERNAL", None)]
    #[case("SPY.ALPACA-1-SECOND-LAST-EXTERNAL", None)]
    fn validates_equity_bar_timeframes(#[case] bar_type: &str, #[case] expected: Option<&str>) {
        let bar_type = BarType::from(bar_type);
        assert_eq!(
            timeframe(bar_type, PriceType::Last).ok().as_deref(),
            expected
        );
    }
}
