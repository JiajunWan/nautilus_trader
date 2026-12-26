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

//! Python bindings for the Alpaca adapter.

mod config;
mod factories;

use nautilus_core::{
    python::{to_pyruntime_err, to_pyvalue_err},
    register_pyo3_constants,
};
use nautilus_model::enums::OptionKind;
use nautilus_system::get_global_pyo3_registry;
use pyo3::prelude::*;
use rust_decimal::Decimal;

use crate::{
    common::{
        ALPACA_CLIENT_ID, ALPACA_NAME, ALPACA_VENUE,
        enums::{AlpacaEnvironment, AlpacaOptionFeed, AlpacaOvernightFeed, AlpacaStockFeed},
    },
    config::{AlpacaDataClientConfig, AlpacaExecutionClientConfig},
    factories::{AlpacaDataClientFactory, AlpacaExecutionClientFactory},
};

/// Discovers active option contracts for an exact underlying, including unrecognized series.
///
/// Pass ISO expiry dates to override Alpaca's default near-term window. This read-only
/// request uses Trading API credentials and requires no market data connection.
///
/// In Python, awaiting the result returns a list of dictionaries. Each contains the
/// broker contract fields, `expiration_session`, `instrument_status`, and `specification_source`.
///
/// # Errors
///
/// Returns an error if the filters or credentials are invalid, a request fails, a page token
/// repeats, or a contract falls outside the requested underlying or root. In Python, awaiting
/// the result raises `RuntimeError` for these failures.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_option_catalog", signature = (config, underlying, root=None, expiration_date_gte=None, expiration_date_lte=None))]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[dict[str, typing.Any]]]", imports = ("typing",)))]
fn py_request_option_catalog<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    underlying: String,
    root: Option<String>,
    expiration_date_gte: Option<String>,
    expiration_date_lte: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let entries = crate::request_option_catalog(
            &config,
            &underlying,
            root.as_deref(),
            expiration_date_gte.as_deref(),
            expiration_date_lte.as_deref(),
        )
        .await
        .map_err(|err| to_pyruntime_err(format!("{err:#}")))?;
        let json = serde_json::to_vec(&entries).map_err(to_pyruntime_err)?;
        Python::attach(|py| {
            PyModule::import(py, "json")?
                .call_method1("loads", (pyo3::types::PyBytes::new(py, &json),))
                .map(Bound::unbind)
        })
    })
}

/// Fetches the latest snapshots for one to 100 OCC symbols, including individual spread legs.
/// Missing contracts are absent from the returned map. The default snapshot feed is OPRA.
///
/// # Errors
///
/// Returns an error if the symbol list or credentials are invalid, the feed request fails,
/// a page token repeats, or a snapshot is invalid or belongs to an unrequested symbol.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_option_snapshots")]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[dict[str, AlpacaOptionSnapshot]]", imports = ("typing",)))]
fn py_request_option_snapshots<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    symbols: Vec<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        crate::request_option_snapshots(&config, &symbols)
            .await
            .map_err(|err| to_pyruntime_err(format!("{err:#}")))
    })
}

/// Fetches all pages of a chain, optionally filtered by exact root and ISO expiry.
/// Market Data accepts a direct series path such as SPXW. The default snapshot feed is OPRA.
///
/// Use `AlpacaOptionChainFilter` in Rust or the optional Python keyword arguments to filter
/// by option type (`call` or `put`), inclusive strike bounds, or an inclusive expiry range.
/// An exact expiry and an expiry range are mutually exclusive.
///
/// # Errors
///
/// Returns an error if the filters or credentials are invalid, the feed request fails,
/// a page token repeats, or a snapshot is invalid or falls outside the requested filters.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_option_chain_snapshot", signature = (
    config, underlying, root=None, expiration_date=None, *,
    option_type=None, strike_price_gte=None, strike_price_lte=None,
    expiration_date_gte=None, expiration_date_lte=None,
))]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[dict[str, AlpacaOptionSnapshot]]", imports = ("typing",)))]
#[expect(clippy::too_many_arguments)]
fn py_request_option_chain_snapshot<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    underlying: String,
    root: Option<String>,
    expiration_date: Option<String>,
    option_type: Option<&str>,
    strike_price_gte: Option<Decimal>,
    strike_price_lte: Option<Decimal>,
    expiration_date_gte: Option<String>,
    expiration_date_lte: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    let option_kind = option_type
        .map(str::parse::<OptionKind>)
        .transpose()
        .map_err(|_| to_pyvalue_err("Expected option_type to be 'call' or 'put'"))?;
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        crate::AlpacaOptionChainFilter {
            root: root.as_deref(),
            expiration_date: expiration_date.as_deref(),
            expiration_date_gte: expiration_date_gte.as_deref(),
            expiration_date_lte: expiration_date_lte.as_deref(),
            option_kind,
            strike_price_gte,
            strike_price_lte,
        }
        .request(&config, &underlying)
        .await
        .map_err(|e| to_pyruntime_err(format!("{e:#}")))
    })
}

/// Fetches the latest eligible trades on the configured primary stock feed.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_latest_stock_trades")]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[dict[str, model.TradeTick]]", imports = ("typing",)))]
fn py_request_latest_stock_trades<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    symbols: Vec<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        crate::request_latest_stock_trades(&config, &symbols)
            .await
            .map_err(|e| to_pyruntime_err(format!("{e:#}")))
    })
}

/// Fetches the latest index values keyed by ticker.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_latest_index_values")]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[dict[str, model.IndexPriceUpdate]]", imports = ("typing",)))]
fn py_request_latest_index_values<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    symbols: Vec<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        crate::request_latest_index_values(&config, &symbols)
            .await
            .map_err(|e| to_pyruntime_err(format!("{e:#}")))
    })
}

/// Fetches the latest available one-minute INDEX bars keyed by ticker.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_latest_index_bars")]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[dict[str, model.Bar]]", imports = ("typing",)))]
fn py_request_latest_index_bars<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    symbols: Vec<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        crate::request_latest_index_bars(&config, &symbols)
            .await
            .map_err(|e| to_pyruntime_err(format!("{e:#}")))
    })
}

/// Fetches an index history over an inclusive RFC 3339 interval in ascending order.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.alpaca")]
#[pyfunction(name = "request_index_values", signature = (config, symbol, start, end, limit=None))]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[model.IndexPriceUpdate]]", imports = ("typing",)))]
fn py_request_index_values<'py>(
    py: Python<'py>,
    config: AlpacaDataClientConfig,
    symbol: String,
    start: &str,
    end: &str,
    limit: Option<usize>,
) -> PyResult<Bound<'py, PyAny>> {
    let start = start.parse().map_err(to_pyvalue_err)?;
    let end = end.parse().map_err(to_pyvalue_err)?;
    let limit = limit
        .map(std::num::NonZeroUsize::try_from)
        .transpose()
        .map_err(to_pyvalue_err)?;
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        crate::request_index_values(&config, &symbol, start, end, limit)
            .await
            .map_err(|e| to_pyruntime_err(format!("{e:#}")))
    })
}

/// Exposed through `nautilus_trader.adapters.alpaca`.
///
/// # Errors
///
/// Returns an error if the module or factory registry cannot be initialized.
#[pymodule]
pub fn alpaca(_: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    register_pyo3_constants!(
        "nautilus_trader.adapters.alpaca",
        m,
        ALPACA = ALPACA_NAME,
        ALPACA_CLIENT_ID = *ALPACA_CLIENT_ID,
        ALPACA_VENUE = *ALPACA_VENUE,
    );
    m.add_function(wrap_pyfunction!(py_request_index_values, m)?)?;
    m.add_function(wrap_pyfunction!(py_request_latest_index_bars, m)?)?;
    m.add_function(wrap_pyfunction!(py_request_latest_index_values, m)?)?;
    m.add_function(wrap_pyfunction!(py_request_latest_stock_trades, m)?)?;
    m.add_function(wrap_pyfunction!(py_request_option_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(py_request_option_snapshots, m)?)?;
    m.add_function(wrap_pyfunction!(py_request_option_chain_snapshot, m)?)?;
    m.add_class::<crate::AlpacaOptionSnapshot>()?;
    m.add_class::<AlpacaEnvironment>()?;
    m.add_class::<AlpacaStockFeed>()?;
    m.add_class::<AlpacaOvernightFeed>()?;
    m.add_class::<AlpacaOptionFeed>()?;
    m.add_class::<AlpacaDataClientConfig>()?;
    m.add_class::<AlpacaDataClientFactory>()?;
    m.add_class::<AlpacaExecutionClientConfig>()?;
    m.add_class::<AlpacaExecutionClientFactory>()?;

    let registry = get_global_pyo3_registry();
    registry
        .register_factory_extractor(ALPACA_NAME.to_owned(), |py, value| {
            Ok(Box::new(value.extract::<AlpacaDataClientFactory>(py)?))
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_exec_factory_extractor(ALPACA_NAME.to_owned(), |py, value| {
            Ok(Box::new(value.extract::<AlpacaExecutionClientFactory>(py)?))
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor("AlpacaDataClientConfig".to_owned(), |py, value| {
            Ok(Box::new(value.extract::<AlpacaDataClientConfig>(py)?))
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor("AlpacaExecutionClientConfig".to_owned(), |py, value| {
            Ok(Box::new(value.extract::<AlpacaExecutionClientConfig>(py)?))
        })
        .map_err(to_pyruntime_err)?;

    Ok(())
}
