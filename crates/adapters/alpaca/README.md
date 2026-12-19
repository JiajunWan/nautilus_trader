# nautilus-alpaca

[![build](https://github.com/nautechsystems/nautilus_trader/actions/workflows/build.yml/badge.svg?branch=develop)](https://github.com/nautechsystems/nautilus_trader/actions/workflows/build.yml)
![license](https://img.shields.io/github/license/nautechsystems/nautilus_trader?color=blue)
[![Discord](https://img.shields.io/badge/Discord-%235865F2.svg?logo=discord&logoColor=white)](https://discord.gg/NautilusTrader)

[NautilusTrader](https://nautilustrader.io) adapter for [Alpaca](https://alpaca.markets/).

The `nautilus-alpaca` crate provides instrument loading, live and historical market data, and
order execution for US equities and options through the
[Alpaca Trading and Market Data APIs](https://docs.alpaca.markets/us/). It includes HTTP and
WebSocket clients, live-node factories, and optional Python bindings.

## NautilusTrader

[NautilusTrader](https://nautilustrader.io) is an open-source, production-grade, Rust-native trading engine
with a deterministic, event-driven architecture for multi-asset, multi-venue systems.

The system spans research, simulation, and live execution, providing research-to-live semantic parity.

## Configuration

The data and execution clients default to paper trading. For live trading, select
`AlpacaEnvironment::Live` in Rust or `AlpacaEnvironment.LIVE` in Python and use live credentials.

See the [integration guide](../../../docs/integrations/alpaca.md#configuration) for client settings,
environment variables, and connection setup.

## Feature flags

Feature flags control code inclusion for Rust builds and Python bindings.

- `examples` enables the paper trading and option data examples.
- `extension-module` builds the crate as a Python extension module.
- `high-precision` (default) enables
  [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
  for 128-bit prices, quantities, and money.
- `python` enables Python bindings through [PyO3](https://pyo3.rs).

## Documentation

- [Integration guide](../../../docs/integrations/alpaca.md)
- [Rust examples](examples/)
- [Python setup example](../../../docs/integrations/alpaca.md#python-setup)
- [Paper smoke test](../../../docs/integrations/alpaca.md#paper-smoke-test)

Run `cargo doc --locked -p nautilus-alpaca --features python --no-deps` from the repository root
to build the Rust API reference.

## License

Licensed under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

---

NautilusTrader™ is developed and maintained by Nautech Systems, a technology
company specializing in the development of high-performance trading systems.
For more information, visit <https://nautilustrader.io>.

Use of this software is subject to the [Disclaimer](https://nautilustrader.io/legal/disclaimer/).

<img src="https://github.com/nautechsystems/nautilus_trader/raw/develop/assets/nautilus-logo-white.png" alt="NautilusTrader logo" width="300" height="auto"/>

© 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
