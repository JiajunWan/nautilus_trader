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

//! Read-only Alpaca market data queries outside the streaming cache.

use std::{collections::BTreeMap, num::NonZeroUsize};

use jiff::Timestamp;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::data::{Bar, IndexPriceUpdate, TradeTick};
use serde::{Deserialize, de::DeserializeOwned};

use crate::{
    config::AlpacaDataClientConfig,
    http::AlpacaHttpClient,
    market_data::{
        HistoryKind, HistoryRequest, INDEX_PRICE_PRECISION, IndexValue, StockBar, StockTrade,
        symbol_history,
    },
    market_stream::index_bar_type,
    provider::instrument_id,
};

#[derive(Deserialize)]
struct LatestValues {
    values: BTreeMap<String, IndexValue>,
}

#[derive(Deserialize)]
struct LatestBars {
    bars: BTreeMap<String, StockBar>,
}

#[derive(Deserialize)]
struct LatestTrades {
    trades: BTreeMap<String, StockTrade>,
}

async fn latest<T: DeserializeOwned>(
    config: &AlpacaDataClientConfig,
    symbols: &[String],
    path: &str,
    feed: Option<&str>,
) -> anyhow::Result<T> {
    anyhow::ensure!(!symbols.is_empty(), "Expected at least one Alpaca symbol");

    for symbol in symbols {
        anyhow::ensure!(
            !symbol.is_empty() && !symbol.contains(','),
            "Expected one ticker per symbol"
        );
    }

    let names = symbols.join(",");
    let mut params = vec![("symbols", names.as_str())];

    if let Some(feed) = feed {
        params.push(("feed", feed));
    }

    AlpacaHttpClient::for_market_data(config)?
        .get(path, &params)
        .await
}

/// Returns the latest eligible stock trades on the configured primary feed.
/// Alpaca excludes some trade conditions including odd lots from this endpoint.
///
/// # Errors
///
/// Returns an error for invalid input, a failed request or invalid trade data.
pub async fn request_latest_stock_trades(
    config: &AlpacaDataClientConfig,
    symbols: &[String],
) -> anyhow::Result<BTreeMap<String, TradeTick>> {
    let response: LatestTrades = latest(
        config,
        symbols,
        "/v2/stocks/trades/latest",
        Some(config.stock_feed.as_str()),
    )
    .await?;
    let observed = get_atomic_clock_realtime().get_time_ns();
    response
        .trades
        .into_iter()
        .map(|(symbol, row)| {
            let trade = row.tick(instrument_id(&symbol)?, Some(observed))?;
            Ok((symbol, trade))
        })
        .collect()
}

/// Returns the latest index points keyed by underlying ticker.
///
/// # Errors
///
/// Returns an error for invalid input, a failed request or invalid index data.
pub async fn request_latest_index_values(
    config: &AlpacaDataClientConfig,
    symbols: &[String],
) -> anyhow::Result<BTreeMap<String, IndexPriceUpdate>> {
    let response: LatestValues =
        latest(config, symbols, "/v1beta1/indices/latest/values", None).await?;
    let observed = get_atomic_clock_realtime().get_time_ns();
    response
        .values
        .into_iter()
        .map(|(symbol, row)| {
            let update = row.update(instrument_id(&symbol)?, Some(observed))?;
            Ok((symbol, update))
        })
        .collect()
}

/// Returns the latest available minute bar for each index with data.
///
/// # Errors
///
/// Returns an error for invalid input, a failed request or invalid bar data.
pub async fn request_latest_index_bars(
    config: &AlpacaDataClientConfig,
    symbols: &[String],
) -> anyhow::Result<BTreeMap<String, Bar>> {
    let response: LatestBars =
        latest(config, symbols, "/v1beta1/indices/latest/bars", None).await?;
    let observed = get_atomic_clock_realtime().get_time_ns();
    response
        .bars
        .into_iter()
        .map(|(symbol, row)| {
            let bar = row.bar(
                index_bar_type(instrument_id(&symbol)?),
                INDEX_PRICE_PRECISION,
                Some(observed),
            )?;
            Ok((symbol, bar))
        })
        .collect()
}

/// Returns historical index values in ascending time order, following Alpaca pagination.
///
/// # Errors
///
/// Returns an error for invalid bounds, a failed request or invalid index data.
pub async fn request_index_values(
    config: &AlpacaDataClientConfig,
    symbol: &str,
    start: Timestamp,
    end: Timestamp,
    limit: Option<NonZeroUsize>,
) -> anyhow::Result<Vec<IndexPriceUpdate>> {
    anyhow::ensure!(start <= end, "Index history start exceeds end");
    anyhow::ensure!(!symbol.contains(','), "Expected a single index symbol");
    let id = instrument_id(symbol)?;

    let spec = HistoryRequest {
        now: get_atomic_clock_realtime().get_time_ns(),
        start: Some(start),
        end: Some(end),
        limit: limit.map(NonZeroUsize::get),
        timeframe: None,
        feeds: Vec::new(),
    };

    let http = AlpacaHttpClient::for_market_data(config)?;
    let (values, error) = symbol_history(
        &http,
        "indices",
        id,
        HistoryKind::Values,
        &spec,
        |row: IndexValue| row.update(id, None).map(Some),
    )
    .await;
    error.map_or(Ok(values), Err)
}
