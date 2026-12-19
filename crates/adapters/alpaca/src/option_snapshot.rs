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

//! Latest contract and option chain snapshots from Alpaca Market Data REST.

use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use jiff::civil::Date;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{OptionGreekValues, OptionGreeks, QuoteTick, TradeTick},
    enums::{GreeksConvention, OptionKind},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    common::enums::AlpacaOptionFeed,
    config::AlpacaDataClientConfig,
    http::{AlpacaHttpClient, PageTokens},
    market_data::{HistoricalOptionTrade, OPTION_PRICE_PRECISION, StockQuote},
    option_provider::{append_option_filters, is_option_symbol, underlying_and_root},
    provider::instrument_id,
};

const SNAPSHOTS: &str = "/v1beta1/options/snapshots";

/// One contract observation. Alpaca timestamps its quote and trade independently.
/// The Greeks have no source timestamp, so both Greeks timestamps use the page receipt time.
#[derive(Clone, Debug, Serialize)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.alpaca")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        frozen,
        get_all,
        module = "nautilus_trader.adapters.alpaca",
        from_py_object
    )
)]
pub struct AlpacaOptionSnapshot {
    /// Market data feed explicitly requested from Alpaca.
    pub feed: AlpacaOptionFeed,
    /// Time the page was observed, in UNIX nanoseconds.
    pub observed_ns: u64,
    /// Latest quote, with its original exchange timestamp.
    pub quote: Option<QuoteTick>,
    /// Latest trade, with its original exchange timestamp.
    pub trade: Option<TradeTick>,
    /// Model IV as a fraction. Can be available independently of the sensitivities.
    pub implied_volatility: Option<f64>,
    /// Alpaca's sensitivities when all five are present.
    pub greeks: Option<OptionGreeks>,
}

#[derive(Deserialize)]
struct Page {
    snapshots: BTreeMap<String, WireSnapshot>,
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSnapshot {
    latest_quote: Option<StockQuote>,
    latest_trade: Option<HistoricalOptionTrade>,
    greeks: Option<WireGreeks>,
    implied_volatility: Option<f64>,
}

#[derive(Deserialize)]
struct WireGreeks {
    delta: Option<f64>,
    gamma: Option<f64>,
    theta: Option<f64>,
    vega: Option<f64>,
    rho: Option<f64>,
}

impl WireGreeks {
    fn values(self) -> Option<OptionGreekValues> {
        Some(OptionGreekValues {
            delta: self.delta?,
            gamma: self.gamma?,
            theta: self.theta?,
            vega: self.vega?,
            rho: self.rho?,
        })
    }
}

impl WireSnapshot {
    fn into_snapshot(
        self,
        symbol: &str,
        feed: AlpacaOptionFeed,
        observed: UnixNanos,
    ) -> Result<AlpacaOptionSnapshot> {
        ensure!(
            is_option_symbol(symbol),
            "Invalid Alpaca option snapshot symbol: {symbol}"
        );
        let id = instrument_id(symbol)?;
        let quote = self
            .latest_quote
            .map(|row| row.tick(id, OPTION_PRICE_PRECISION, Some(observed)))
            .transpose()?;
        let trade = self
            .latest_trade
            .map(|row| row.tick(id, Some(observed)))
            .transpose()?;
        let greeks = self
            .greeks
            .and_then(WireGreeks::values)
            .map(|greeks| OptionGreeks {
                instrument_id: id,
                convention: GreeksConvention::BlackScholes,
                greeks,
                mark_iv: self.implied_volatility,
                bid_iv: None,
                ask_iv: None,
                underlying_price: None,
                open_interest: None,
                ts_event: observed,
                ts_init: observed,
            });
        Ok(AlpacaOptionSnapshot {
            feed,
            observed_ns: observed.as_u64(),
            quote,
            trade,
            implied_volatility: self.implied_volatility,
            greeks,
        })
    }
}

/// Fetches the latest snapshots for one to 100 OCC symbols, including individual spread legs.
/// Missing contracts are absent from the returned map. The default snapshot feed is OPRA.
///
/// # Errors
///
/// Returns an error if the symbol list or credentials are invalid, the feed request fails,
/// a page token repeats, or a snapshot is invalid or belongs to an unrequested symbol.
pub async fn request_option_snapshots(
    config: &AlpacaDataClientConfig,
    symbols: &[String],
) -> Result<BTreeMap<String, AlpacaOptionSnapshot>> {
    ensure!(
        (1..=100).contains(&symbols.len()) && symbols.iter().all(|s| is_option_symbol(s)),
        "Expected one to 100 OCC option symbols"
    );
    let joined = symbols.join(",");
    let rows = fetch(config, SNAPSHOTS, vec![("symbols", joined.as_str())]).await?;
    ensure!(
        rows.keys().all(|s| symbols.contains(s)),
        "Unexpected Alpaca option snapshot symbol"
    );
    Ok(rows)
}

/// Fetches all pages of a chain, optionally filtered by exact root and ISO expiry.
/// Market Data accepts a direct series path such as SPXW. The default snapshot feed is OPRA.
///
/// Use [`AlpacaOptionChainFilter`] in Rust or the optional Python keyword arguments to filter
/// by option type (`call` or `put`), inclusive strike bounds, or an inclusive expiry range.
/// An exact expiry and an expiry range are mutually exclusive.
///
/// # Errors
///
/// Returns an error if the filters or credentials are invalid, the feed request fails,
/// a page token repeats, or a snapshot is invalid or falls outside the requested filters.
pub async fn request_option_chain_snapshot(
    config: &AlpacaDataClientConfig,
    underlying: &str,
    root: Option<&str>,
    expiration_date: Option<&str>,
) -> Result<BTreeMap<String, AlpacaOptionSnapshot>> {
    AlpacaOptionChainFilter {
        root,
        expiration_date,
        ..Default::default()
    }
    .request(config, underlying)
    .await
}

/// Server-side filters for one Alpaca option chain. All bounds are inclusive.
#[derive(Clone, Copy, Debug, Default)]
pub struct AlpacaOptionChainFilter<'a> {
    /// Exact OCC root, for example `SPXW` under `SPX`.
    pub root: Option<&'a str>,
    /// Exact ISO expiry, mutually exclusive with an expiry range.
    pub expiration_date: Option<&'a str>,
    /// Earliest ISO expiry.
    pub expiration_date_gte: Option<&'a str>,
    /// Latest ISO expiry.
    pub expiration_date_lte: Option<&'a str>,
    /// Restricts results to calls or puts.
    pub option_kind: Option<OptionKind>,
    /// Minimum strike price.
    pub strike_price_gte: Option<Decimal>,
    /// Maximum strike price.
    pub strike_price_lte: Option<Decimal>,
}

impl AlpacaOptionChainFilter<'_> {
    /// Requests all pages with the same filters, including for a direct series such as SPXW.
    ///
    /// # Errors
    ///
    /// Returns an error if the filters or credentials are invalid, the feed request fails,
    /// a page token repeats, or a snapshot is invalid or falls outside the requested filters.
    pub async fn request(
        self,
        config: &AlpacaDataClientConfig,
        underlying: &str,
    ) -> Result<BTreeMap<String, AlpacaOptionSnapshot>> {
        let (_, alias) = underlying_and_root(underlying);
        ensure!(
            underlying.starts_with(|c: char| c.is_ascii_uppercase())
                && underlying.bytes().all(|c| c.is_ascii_uppercase()
                    || c.is_ascii_digit()
                    || matches!(c, b'.' | b'-')),
            "Expected one underlying symbol"
        );
        ensure!(
            self.root.is_none() || alias.is_none() || self.root == alias,
            "Conflicting Alpaca option root filters"
        );
        let root = self.root.or(alias);
        let mut query = Vec::new();
        let (mut start, mut end) = append_option_filters(
            &mut query,
            root,
            self.expiration_date_gte,
            self.expiration_date_lte,
        )?;
        if let Some(date) = self.expiration_date {
            ensure!(
                self.expiration_date_gte.is_none() && self.expiration_date_lte.is_none(),
                "Cannot combine an exact expiration date with an expiration range"
            );
            start = Some(date.parse::<Date>()?);
            end = start;
            query.push(("expiration_date", date));
        }

        let right = self.option_kind.map(|kind| match kind {
            OptionKind::Call => ("call", b'C'),
            OptionKind::Put => ("put", b'P'),
        });
        if let Some((kind, _)) = right {
            query.push(("type", kind));
        }
        ensure!(
            self.strike_price_gte.is_none_or(|min| min >= Decimal::ZERO)
                && self.strike_price_lte.is_none_or(|max| max >= Decimal::ZERO)
                && self
                    .strike_price_gte
                    .zip(self.strike_price_lte)
                    .is_none_or(|(min, max)| min <= max),
            "Expected a nonnegative, ordered Alpaca strike price range"
        );
        let min = self
            .strike_price_gte
            .map(|price| price.normalize().to_string());
        let max = self
            .strike_price_lte
            .map(|price| price.normalize().to_string());
        if let Some(price) = &min {
            query.push(("strike_price_gte", price.as_str()));
        }
        if let Some(price) = &max {
            query.push(("strike_price_lte", price.as_str()));
        }

        let rows = fetch(config, &format!("{SNAPSHOTS}/{underlying}"), query).await?;
        for symbol in rows.keys() {
            // All keys have already passed the OCC format check in into_snapshot
            let (series, suffix) = symbol.split_at(symbol.len() - 15);
            ensure!(
                root.is_none_or(|r| r == series),
                "Unexpected root in Alpaca option chain: {symbol}"
            );
            if start.is_some() || end.is_some() {
                // Current OCC series encode a 20xx expiry. Keep the full year of each bound.
                let expiry = Date::new(
                    2000 + suffix[..2].parse::<i16>()?,
                    suffix[2..4].parse()?,
                    suffix[4..6].parse()?,
                )?;
                ensure!(
                    start.is_none_or(|date| expiry >= date)
                        && end.is_none_or(|date| expiry <= date),
                    "Unexpected expiration date in Alpaca option chain: {symbol}"
                );
            }
            ensure!(
                right.is_none_or(|(_, code)| suffix.as_bytes()[6] == code),
                "Unexpected option type in Alpaca option chain: {symbol}"
            );
            if self.strike_price_gte.is_some() || self.strike_price_lte.is_some() {
                let price = Decimal::new(suffix[7..].parse()?, 3);
                ensure!(
                    self.strike_price_gte.is_none_or(|min| price >= min)
                        && self.strike_price_lte.is_none_or(|max| price <= max),
                    "Unexpected strike price in Alpaca option chain: {symbol}"
                );
            }
        }
        Ok(rows)
    }
}

async fn fetch(
    config: &AlpacaDataClientConfig,
    path: &str,
    mut query: Vec<(&str, &str)>,
) -> Result<BTreeMap<String, AlpacaOptionSnapshot>> {
    let http = AlpacaHttpClient::for_market_data(config)?;
    let feed = config.option_feed.unwrap_or(AlpacaOptionFeed::Opra);
    query.extend([("feed", feed.as_str()), ("limit", "1000")]);
    let mut rows = BTreeMap::new();
    let mut seen = PageTokens::default();
    let mut next = None::<String>;
    loop {
        let mut params = query.clone();
        if let Some(token) = next.as_deref() {
            params.push(("page_token", token));
        }
        let page: Page = http.get(path, &params).await?;
        let observed = get_atomic_clock_realtime().get_time_ns();
        for (symbol, raw) in page.snapshots {
            let snapshot = raw.into_snapshot(&symbol, feed, observed)?;
            rows.insert(symbol, snapshot);
        }
        next = page.next_page_token;
        let Some(token) = next.as_ref() else {
            return Ok(rows);
        };
        seen.check(token, "option snapshots")?;
    }
}
