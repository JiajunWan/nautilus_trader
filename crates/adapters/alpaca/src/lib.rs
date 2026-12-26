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

//! Alpaca Trading and Market Data integration for US equities, options and indices.
//!
//! # Feature Flags
//!
//! - `examples` enables the paper trading and option data examples.
//! - `extension-module` builds the crate as a Python extension module.
//! - `high-precision` (default) enables
//!   [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
//!   for 128-bit prices, quantities, and money.
//! - `python` enables Python bindings through [PyO3](https://pyo3.rs).

pub mod common;
pub mod config;
pub mod data;
pub mod execution;
pub mod factories;
pub(crate) mod http;
pub use http::request_option_catalog;
mod latest;
pub use latest::{
    request_index_values, request_latest_index_bars, request_latest_index_values,
    request_latest_stock_trades,
};
mod market_data;
mod market_stream;
mod option_provider;
mod option_snapshot;
mod option_spread;
pub use option_provider::OptionCatalogEntry;
pub use option_snapshot::{
    AlpacaOptionChainFilter, AlpacaOptionSnapshot, request_option_chain_snapshot,
    request_option_snapshots,
};
pub(crate) mod provider;
#[cfg(feature = "python")]
pub mod python;
