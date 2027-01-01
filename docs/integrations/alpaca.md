# Alpaca

The Alpaca adapter connects NautilusTrader to the [Alpaca Trading and Market Data APIs](https://docs.alpaca.markets/us/)
for US equities, options and indices. Equity instrument IDs use the trading symbol and the `ALPACA` venue,
for example `SPY.ALPACA`. Option IDs use the full OCC contract symbol with the same venue.

| Product                                    | Market data                                                        | Order execution                                                                     |
| ------------------------------------------ | ------------------------------------------------------------------ | ----------------------------------------------------------------------------------- |
| [Equities](#market-data)                   | Live and historical quotes, trades, and bars.                      | [Whole shares](#orders), including eligible extended-hours orders.                  |
| [Indices](#index-data)                     | Live and historical index values and bars.                         | Reference data only.                                                                |
| [Options](#option-market-data)             | Live quotes and trades, historical trades and bars, and snapshots. | [Whole contracts](#single-leg-options) on supported equity, ETF, and index options. |
| [Option spreads](#multi-leg-option-orders) | Quotes for individual legs only.                                   | One-lot DAY limit orders with two to four legs.                                     |

## Configuration

`AlpacaDataClientConfig` and `AlpacaExecutionClientConfig` default to the Paper environment.
Set `api_key` and `api_secret` on each config or supply the environment variables for that account.
For live trading, explicitly select `AlpacaEnvironment::Live` in Rust or `AlpacaEnvironment.LIVE`
in Python and use the matching Live credentials.

| Mode  | API key                | API secret                |
| ----- | ---------------------- | ------------------------- |
| Paper | `ALPACA_PAPER_API_KEY` | `ALPACA_PAPER_API_SECRET` |
| Live  | `ALPACA_LIVE_API_KEY`  | `ALPACA_LIVE_API_SECRET`  |

Market data uses the trading credentials by default. If a different account holds your data
subscription, set both `market_data_api_key` and `market_data_api_secret` on the data config.
Instrument discovery and order routing still use the configured trading account.

### Python setup

Register both factories with a `LiveNode`. This example configures the node to load SPY and
use IEX for stock data. `Environment.LIVE` tells NautilusTrader to run in real time.
`AlpacaEnvironment.PAPER` routes orders to Alpaca's paper trading account.

```python
from nautilus_trader.adapters import alpaca
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import TraderId

environment = alpaca.AlpacaEnvironment.PAPER
node = (
    LiveNode.builder("ALPACA-PAPER", TraderId("TRADER-001"), Environment.LIVE)
    .add_data_client(
        alpaca.ALPACA,
        alpaca.AlpacaDataClientFactory(),
        alpaca.AlpacaDataClientConfig(
            environment=environment,
            load_symbols=["SPY"],
            stock_feed=alpaca.AlpacaStockFeed.IEX,
        ),
    )
    .add_exec_client(
        alpaca.ALPACA,
        alpaca.AlpacaExecutionClientFactory(),
        alpaca.AlpacaExecutionClientConfig(environment=environment),
    )
    .build()
)
```

The example builds the node without starting it. For a Rust example that connects to Paper, see the
[Paper smoke test](#paper-smoke-test).

### Endpoints and proxies

Custom REST endpoints require HTTPS and custom WebSocket endpoints require WSS.
For local tests, HTTP and WS accept canonical loopback IP literals such as
`127.0.0.1` and `[::1]`. These connections go directly to the listener. An
explicit proxy with a plaintext endpoint is a configuration error. HTTPS supports
explicit and system proxies, and WSS supports an explicit proxy. Both clients
validate their endpoints before connecting. Trading REST (including instrument
discovery) and private WebSocket overrides must match the configured environment
when they use an official Alpaca trading host. Custom TLS gateways may include
a path prefix. Keep credentials out of endpoint user information.

REST requests and WebSocket handshakes to Alpaca omit the NautilusTrader User-Agent.
An explicitly configured WebSocket proxy receives the shared transport's User-Agent
on its CONNECT request.

### REST rate limits

Within one process, clients and standalone queries share a request budget
for the same API key and REST origin (scheme, host and port). Paper and
Live trading have separate budgets. Instrument discovery uses the Trading API
budget, while the trading calendar and Market Data API each have their own.
Use the same market data credentials across clients that share a subscription.

Each budget starts at 200 requests per minute. The adapter charges each
request once before sending it. The latest `X-RateLimit-Limit` sets the
capacity and refill rate while preserving local usage. Capacity refills
continuously up to one minute's allowance. At 200 requests per minute,
one request becomes available every 300 ms.

Reads and order commands can each use the entire shared Trading API budget.
Instrument discovery or reconciliation can exhaust it before an order command.
The adapter ignores `X-RateLimit-Remaining`. Restarting the process starts
with a full local budget. Earlier requests and traffic from other processes
can leave less capacity at Alpaca and cause HTTP 429 responses.

Reads sharing a budget acquire capacity in arrival order. Once admitted, they
can run concurrently. Waiting counts toward `http_timeout_secs`. If the wait
would use up the timeout, the read fails locally. Order submissions, modifications and
cancellations never queue for capacity. When the local budget is exhausted,
the adapter sends no request and emits `OrderRejected`, `OrderModifyDenied`
or `OrderCancelDenied`, respectively. For a locally throttled modification or
cancellation, `causation_id` identifies the command and `venue_order_id` identifies
the target order, even if the cache still shows its predecessor.

The adapter passes `X-RateLimit-Reset` on HTTP 429 to the recovery and fee
retry logic. A broker HTTP 429 leaves the command outcome uncertain.
The adapter uses trade updates and reconciliation to resolve it and never
automatically resubmits the command.

### Connection readiness

A successful `connect()` means every configured market feed has authenticated its
current WebSocket connection. The execution client also waits for the broker to
confirm `trade_updates` and for the initial account to appear in the engine cache.
If the private connection changes during startup, it reconciles the gap before
reporting ready. Calling `connect()` during recovery waits for the existing session.
A handshake timeout triggers authentication on a fresh connection. During
reauthentication, market feeds also retry on a fresh connection after error
`406` (connection limit) or `500` (internal error). Both errors fail the initial
connection immediately. Other explicit authentication rejections are reported
to the caller waiting for readiness.

### WebSocket heartbeats and recovery

Each market data and trading WebSocket sends a Ping every 30 seconds. The
transport reconnects after about 90 seconds without an inbound frame. A Pong
keeps the connection active during quiet markets and outside trading hours.
Check the age of the last quote before using it.

In a Python strategy running on a `LiveNode`, call `self.subscribe_socket_state()`
in `on_start` to receive [socket state changes](../concepts/live.md#socket-transport-state)
in `on_socket_state`. To monitor one connection, pass the configured `client_id`
and the corresponding `endpoint` as filters.

| Connection    | Endpoint                                                       |
| ------------- | -------------------------------------------------------------- |
| Stocks        | `alpaca-sip-data-streams` or `alpaca-iex-data-streams`         |
| Overnight     | `alpaca-boats-data-streams` or `alpaca-overnight-data-streams` |
| Options       | `alpaca-opra-data-streams` or `alpaca-indicative-data-streams` |
| Indices       | `alpaca-indices-data-streams`                                  |
| Trade updates | `alpaca-user-streams`                                          |

The transport handles recovery automatically. To request a manual reconnect
for one socket, call
`self.reconnect_socket(event.client_id, event.endpoint)` with the identifiers
from its state event. The call queues a request. An accepted request produces
`Disconnected` followed by `Connected` when the transport recovers.

`Connected` reports transport availability only. Market feeds authenticate
again and restore the current subscriptions. The trading client confirms
`trade_updates` and reconciles orders, fills and account state before accepting
new orders or modifications. A disconnect alone does not resolve in-flight orders.

### Diagnostics and order rejections

Diagnostic output omits API credentials and custom HTTP, WebSocket and proxy URLs.
Connection and authentication errors report the failing operation and the available
status or broker code. The HTTP client masks any matching configured API key or
secret in the broker's error message. Invalid response payloads report the JSON
error category and location.

When Alpaca rejects a REST order command, `OrderRejected`, `OrderModifyRejected`
and `OrderCancelRejected` normally carry the broker's message in `reason`.
For example, HTTP 403 with code `40310000` can report `insufficient buying power`.
Other HTTP 403 responses yield `access forbidden`. HTTP 401 responses yield
`authentication rejected`. Both fixed reasons include the broker code when available.

The HTTP status stays in the diagnostic log. The adapter collapses whitespace
and control characters into single spaces and limits the reason to 256 characters.
For business rejections, an empty or missing message yields
`Order command rejected` with the broker code when available.

If REST and the private stream both confirm a rejected submission, the first
confirmation determines the reason. The adapter emits one rejection per order.
When the stream confirms first, the adapter uses its standard stream message.

If the private stream or reconciliation has already confirmed acceptance or a
fill, a late rejection of the original POST is logged and leaves the order
unchanged. For a Bracket, OTO, or OCO submitted in one POST, confirmation of
one member preserves the group while the client identifies the other members.
Subsequent order rejections from the private stream and rejections of modify
or cancel commands still follow their normal event paths.

## Market data

### Equity feeds

Choose `AlpacaStockFeed::Sip` (default) or `Iex`. Alpaca extended SIP coverage
to the overnight session beginning [December 6, 2026][alpaca-overnight-launch].
When SIP and an overnight feed are both configured, the adapter selects the source for equity quotes,
trades and one-minute bars by event time in `America/New_York`.

| Eastern time   | Source                    |
| -------------- | ------------------------- |
| 04:00 to 20:00 | SIP                       |
| 20:00 to 21:00 | Configured overnight feed |
| 21:00 to 04:00 | SIP                       |

Boundaries include the start and exclude the end. Bars use the opening timestamp,
so the 20:59 bar belongs to the overnight feed even if it arrives after 21:00.
Missing data from the selected source leaves a gap. The overnight source is
`AlpacaOvernightFeed::Boats` for direct Blue Ocean data or
`AlpacaOvernightFeed::Overnight` for Alpaca's derived live feed.

Historical equity quotes, trades and one-minute bars use the same selection.
The client queries only BOATS for windows entirely within the 20:00 hour
and only SIP for windows entirely outside that hour. A bar closing at 21:00
belongs to BOATS because it opened at 20:59.
Before the first 23/5 session, historical requests retain coverage from both feeds.
A single configured feed and IEX configurations keep their existing behavior.
To query an individual historical source directly, set `params["feed"]` to
`"sip"`, `"iex"` or `"boats"`.

[alpaca-overnight-launch]: https://docs.alpaca.markets/us/docs/nms-exchanges-235-overnight-dec-6-2026

### Last trade

Call `self.subscribe_trades(instrument_id)` for live trades. Read `trade.price` in `on_trade` or
use `self.cache.price(instrument_id, PriceType.LAST)` for the most recent cached trade.
For a one-off query, `await request_latest_stock_trades(config, ["SPY"])` returns
a dictionary of trade ticks on the primary stock feed. Alpaca's
[latest trades endpoint](https://docs.alpaca.markets/us/reference/stocklatesttrades-1)
excludes some trade conditions, including odd lots, so its price can differ from the stream.
The standalone queries below and the latest trades query leave the streaming cache unchanged.

### Index data

Set `index_symbols=["SPX", "VIX"]` on `AlpacaDataClientConfig` to load index
definitions and enable the separate [index WebSocket](https://docs.alpaca.markets/us/docs/real-time-index-data).
The list defines which indices the client manages for subscriptions and historical bars.
Strategies subscribe to individual indices at runtime. The default empty list disables
the index connection. Check index entitlements separately
from SIP and OPRA before enabling it. Index authentication failure prevents the configured
data client from starting. Use uppercase index tickers such as `SPX` even for weekly
options with the `SPXW` root.

Subscribe with `self.subscribe_index_prices(InstrumentId.from_str("SPX.ALPACA"))`.
Read `index_price.value` in `on_index_price` or use `self.cache.price(instrument_id, PriceType.INDEX)`.
Values are in index points. Index bars have zero volume. For native live minute bars use
`SPX.ALPACA-1-MINUTE-INDEX-EXTERNAL`. For local aggregation from index values use
`SPX.ALPACA-5-MINUTE-INDEX-INTERNAL`. Request historical external INDEX bars through
`request_bars` without a stock feed override.

Python also exposes standalone async queries from `nautilus_trader.adapters.alpaca`.
These calls use the market data credentials and need no active streaming client.

- `await request_latest_index_values(config, ["SPX", "VIX"])` returns index updates by ticker.
- `await request_latest_index_bars(config, ["SPX"])` returns the latest minute bars by ticker.
- `await request_index_values(config, "VIX", "2026-12-16T14:30:00Z", "2026-12-16T15:00:00Z")`
  returns updates in ascending time order, optionally bounded by a positive `limit`.

### Historical request windows

The Alpaca data client returns historical bars, trades and quotes in chronological order.
The bounds it receives determine which records count toward a positive `limit`.

| Request                       | Selection                                                                |
| ----------------------------- | ------------------------------------------------------------------------ |
| With `start`                  | From `start` through `end`, keeping the earliest records if limited.     |
| Without `start`, with `limit` | The most recent records through `end`, including earlier days as needed. |
| Only `end`                    | From midnight in New York on the date of `end` through `end`.            |
| No bounds or limit            | Alpaca's default window for the current day.                             |

When `end` is omitted, Alpaca determines the latest available time for the feed.
With SIP and overnight history enabled, the client uses the same request time
for every symbol and checks each event against its feed's time window.
For example, a BOATS quote timestamped just after 21:00 New York time is
excluded even if the client sent the request just before 21:00.

Both feeds share one limit. The client reads forward from `start` or backward
from the latest eligible event when `start` is omitted. If SIP has one complete
quote since 21:00, a request for the latest 20 quotes asks BOATS for the
preceding 19. For limited quote and trade requests, the client reads one
feed at a time per symbol.

In a strategy, `request_quotes` and `request_trades` accept `limit` only for a
single instrument. For multiple instruments, omit `limit` or send a separate
request per instrument. When called directly, the Rust `AlpacaDataClient` can
query up to four symbols concurrently with one `limit` shared across all symbols.

After checking at most two sessions individually, the client pages the remaining
range. Empty sessions follow the same rule, including weekends and holidays.
For example, `self.request_bars(bar_type, limit=20)` can reach back across
a weekend to return the latest 20 completed bars.

For one-minute bars with a `start` and a `limit`, the client checks how many
minutes remain in the first two sessions. If the requested count exceeds that
capacity, it queries SIP and the first BOATS hour in parallel. It only requests
later BOATS sessions that could contribute to the result. The merged bars
still respect the shared limit.

A failed request can still deliver partial history. Check `failure_reason` in
`on_data_response` before relying on it.

### Timestamps and quote filtering

External live equity bars use one-minute LAST aggregation. Historical bars retain the
Alpaca opening timestamp as `ts_event` and use the bar-window close for
`ts_init`. Historical equity, index and option bar requests include both bounds on
`ts_init`. The adapter starts one period earlier and counts only bars closing
inside the requested window toward `limit`. Daily, weekly and monthly bars use
the New York calendar. For example, a request for the 09:31 and 09:32 closes
of one-minute bars returns the bars that opened at 09:30 and 09:31.
Historical quotes and trades use the event timestamp for both fields.

Streamed stock and option quotes and historical stock `QuoteTick` responses
require a positive price and size on both sides. Valid locked quotes are
published. When either side is withdrawn, the cache retains its last complete
quote, so consumers should check its age. Only complete historical quotes count
toward `limit`. The latest complete quote can predate a withdrawal. On-demand
option snapshots retain the venue data.

### Price precision

Equity market data starts at four decimal places. Option quotes, trades,
snapshots and historical bars start at two. The adapter drops redundant
trailing zeros and preserves additional significant digits. Both sides of
a quote share one precision, as do all four prices of a bar. An SPXW trade
at `19.96`, for example, retains its reported price.

Nautilus validates precision when writing a Parquet batch. Separate records
with different price or size precisions into compatible batches. The backtest
matching engine also requires data precision to match the instrument. Refresh
older option snapshots and bars stored at four places before mixing them with
new two-place data. Keep genuinely finer prices intact.

### Equity trading status

Call `subscribe_instrument_status` for a stock or ETF to receive standard
`InstrumentStatus` events from the configured SIP or IEX WebSocket. The adapter
restores confirmed subscriptions after reconnect. Events describe transitions as
they arrive. A subscription acknowledgement supplies no initial state and does
not replay transitions missed while disconnected.

CTA codes `2` and `3` mean halted and resumed. UTP `H` and `P` mean halted and
paused. UTP `Q` enables quoting while trading remains halted, and `T` resumes
trading. Other status codes, such as imbalance notices, do not publish a
halt or resumption. The event carries the feed timestamp, the status code and
message in `trading_event`, and the reason code and message in `reason` when
available. [Alpaca Trading Status](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data#trading-status)

### Instrument definition refresh

The data client reads definitions from the Trading API at startup, after a
market data connection reauthenticates, and every 60 minutes. Set
`update_instruments_interval_mins` to change the interval. Zero disables
the timer and leaves reconnect and explicit refreshes active.

Omit `load_symbols` or set it to `None` to discover all active US equities on each refresh.
Set `load_symbols=["SPY"]` to preload specific stocks or `load_symbols=[]` to skip equity
preloading. If you previously used `[]` for all equities, omit the field instead.
These settings leave the stock WebSocket enabled. Refreshes also include
`load_option_symbols` and instruments with active definition, quote, trade or bar
subscriptions. Removing the last subscription drops the ID from future
refreshes unless configuration still includes it. An execution-only node reads
definitions for its positions and open orders when connecting. Each list can
retry one transient read failure within its existing startup time budget. An
open-order retry resumes at the failed page. A successful list still supplies
instrument IDs if the other list fails. A missing definition gets one more
lookup after a transient failure within the definition loading budget. A spread
reuses available leg definitions. [Startup reconciliation](#execution-reconciliation)
checks the definitions in the cache without requesting them again.

For each instrument, the latest REST request start time wins. An unchanged
definition advances that time without sending another update. A first definition
subscription receives the current definition. An unbounded instrument request
publishes changes before returning the current definitions to its caller.
A request with a Nautilus `start` or `end` returns a separate snapshot.
Option expiry filters select contracts for that query without adding the chain
to periodic refreshes. A failed background lookup preserves the previous
definition. Explicit lookup failures reach the caller through the request error channel.

Each accepted instrument, quote, trade, or bar request produces one terminal result.
Stopping the client completes outstanding requests with their original request IDs and a
failure reason. A late response cannot publish definitions into the next session.

If a historical quote, trade, or bar request fails partway through, the client keeps usable
rows from earlier pages and other symbols or feeds. A row conversion error skips only that
row. Historical callbacks and registered indicators receive the usable data before
`on_data_response` reports the first error in request order. Check `failure_reason` before
treating [historical warmup](../concepts/actors.md#historical-completion) as complete.

### Option market data

Set `option_feed` to `AlpacaOptionFeed::Opra` in Rust or
`AlpacaOptionFeed.OPRA` in Python to enable real-time option quotes and
trades. OPRA requires an Alpaca data entitlement and its signed agreement.
`Indicative` is available as an explicit alternative. Option subscriptions
use their own connection and the complete OCC symbol with venue `ALPACA`.
Set `load_option_symbols` to publish selected contracts at startup.

Use the standard history requests for option trades and externally aggregated
LAST bars on individual OCC contracts. A trade request can include both stock
and option contract IDs and returns one chronological batch. For option-only
trade requests, the client queries up to four contracts concurrently, even
with overnight equity data enabled. Request each bar type separately.
Option historical trades and bars use Alpaca's account data
entitlement and accept no feed override. For mixed stock and option trade
requests, leave the feed parameter unset. Real-time `option_feed` selects the
WebSocket feed. Alpaca currently has no supported historical option quote
endpoint in this adapter.

#### Contract discovery

Query the Trading API contract directory by underlying to discover active roots, including
new listings. Each row retains the broker's OCC symbol, underlying, and root. This example
uses trading credentials to look up SPX contracts expiring in the next 30 days.
Run the Python requests in an async function or a notebook that supports `await`.

```python
from datetime import date
from datetime import timedelta

from nautilus_trader.adapters.alpaca import AlpacaDataClientConfig
from nautilus_trader.adapters.alpaca import request_option_catalog

today = date.today()
rows = await request_option_catalog(
    AlpacaDataClientConfig(),
    "SPX",
    expiration_date_gte=today.isoformat(),
    expiration_date_lte=(today + timedelta(days=30)).isoformat(),
)
roots = {
    (row["root_symbol"], row["expiration_session"] or "-", row["instrument_status"])
    for row in rows
}
for root, session, status in sorted(roots):
    print(root, session, status)
```

Supply `root="SPXO"` to filter this directory to one root. Without an explicit
expiry window, Alpaca limits the default query to the upcoming weekend. The Rust example
counts contracts by root. Replace `START_DATE` and `END_DATE` with dates in `YYYY-MM-DD` format.

```sh
cargo run -p nautilus-alpaca --features examples --example alpaca-option-data -- \
    --catalog SPX START_DATE END_DATE
```

For strategy instruments, use `request_instrument` with an exact OCC contract ID
or `request_instruments` with `params["option_underlying"]`. Both the directory
and the instrument chain accept explicit expiry bounds. The chain also accepts
`params["root_symbol"]`. Existing `option_underlying="SPXO"` and `"SPXW"` calls
continue to select those roots. Set `params["force_instrument_update"]` to
`true` when a Nautilus catalog is configured and fresh broker definitions are needed.

A failed chain request can still deliver verified contracts through `on_instrument`.
Check `failure_reason` in `on_data_response` before treating the chain as complete.
For example, if the calendar lookup fails, the response can include AM-settled
contracts while omitting PM-settled contracts that require a closing time.
The standalone `request_option_catalog` query fails if any page fails.

The instrument chain includes standard equity and ETF contracts and index
contracts with verified specifications. A newly observed index root remains
visible in the directory with its broker fields and a null expiration session
until its settlement rules are known. A standard index contract without a
verified series is marked `unknown_series`. Contracts outside the supported
specifications are marked `unsupported_contract`. A `ready` row has a supported
instrument definition. The broker reports `tradable` separately.
Group chain rows by underlying and root, keeping the complete OCC symbol for
subscriptions and broker reconciliation. For SPX, the directory exposes
`asset_class="index"`, `underlying_symbol="SPX"` and the optional display name
`underlying_name="S&P 500 Index"`.

#### Index option expirations

SPX, SPXO and SPXW share the index underlying `SPX`. SPX and SPXO use AM
settlement and retain a nominal expiry of 09:30 New York time. For PM-settled
SPXW, `expiration_ns` follows the [expiration-day close](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications/)
in New York, normally 16:00 or 13:00 on a half day. This timestamp describes
the expiring series. Broker order cutoffs and settlement posting times can differ.

Single-contract and chain requests share the [Alpaca trading calendar](https://docs.alpaca.markets/us/reference/legacycalendar)
within each client. A chain loads missing dates in one `/v2/calendar` request
across all contract pages. If the calendar request fails or omits a required
date, the instrument or chain request fails and can be retried. Directory
queries only return expiry dates and do not fetch the calendar.

Use the [index feed](#index-data) for SPX spot values. For direct OPRA chain snapshots of SPXO, use
`/v1beta1/options/snapshots/SPXO`.

#### Streaming example

For a read-only check of Paper instrument definitions and OPRA ticks, pass
one or more active OCC contract symbols. Tick counts depend on the contracts
and time of day.

```sh
cargo run -p nautilus-alpaca --features examples --example alpaca-option-data -- OCC_SYMBOL
```

See [Alpaca Index Options](https://docs.alpaca.markets/us/docs/index-options)
and [real-time option data](https://docs.alpaca.markets/us/docs/real-time-option-data).

### On-demand option snapshots

Use the Market Data REST snapshot to select contracts by delta or IV. Both
async calls return a dictionary keyed by full OCC symbol. Each chain page
uses the same server-side filters. You can specify an OCC root, an option
type (`call` or `put`), inclusive strike bounds and either an exact ISO
`expiration_date` or inclusive expiry bounds. Both ranges allow one-sided
bounds. A contract request accepts one to 100 OCC symbols, including spread legs.

```python
from datetime import date
from datetime import timedelta
from decimal import Decimal

from nautilus_trader.adapters.alpaca import AlpacaDataClientConfig
from nautilus_trader.adapters.alpaca import request_option_chain_snapshot
from nautilus_trader.adapters.alpaca import request_option_snapshots

config = AlpacaDataClientConfig()
today = date.today()
chain = await request_option_chain_snapshot(
    config,
    "SPXW",
    option_type="call",
    strike_price_gte=Decimal("6800"),
    strike_price_lte=Decimal("7300"),
    expiration_date_gte=today.isoformat(),
    expiration_date_lte=(today + timedelta(days=7)).isoformat(),
)
selected = [s for s, row in chain.items() if row.greeks and 0.25 <= row.greeks.delta <= 0.35]
if selected:
    contract = await request_option_snapshots(config, selected[:1])
```

Rust callers can use `AlpacaOptionChainFilter` with `option_kind` set to
`Some(OptionKind::Call)` or `Some(OptionKind::Put)` and call
`filter.request(&config, "SPXW").await?`. The original
`request_option_chain_snapshot` signature still accepts an exact expiry and root.

The default snapshot feed is OPRA. Set `option_feed=AlpacaOptionFeed.INDICATIVE`
for indicative data. Each observation identifies the requested feed. Trades
and quotes retain their source timestamps. Alpaca supplies no calculation
timestamp for its model Greeks, so both `OptionGreeks` timestamps use the page
receipt time (`observed_ns`). A chain can span multiple observation times.
Check `implied_volatility` independently of `greeks`. IV uses fractional units,
and a missing sensitivity makes the five-value `OptionGreeks` unavailable.
Alpaca documents missing Greeks on same-day expirations and when quotes or model inputs are unavailable.
An omitted contract has no entry. For spreads, the response contains each
leg's own sensitivities. Calls run only when requested.
[Alpaca Market Data FAQ](https://docs.alpaca.markets/us/docs/market-data-faq#why-are-greeks--implied-volatility-missing-for-some-contract-symbols)

The read-only Paper example prints JSON for a chain or individual contracts. Replace `EXPIRY`
with an upcoming SPY expiration date in `YYYY-MM-DD` format and `OCC_SYMBOL` with an active contract.

```sh
cargo run -p nautilus-alpaca --example alpaca-option-snapshots -- --chain SPY EXPIRY
cargo run -p nautilus-alpaca --example alpaca-option-snapshots -- --contracts OCC_SYMBOL
```

## Orders

The adapter handles whole-share orders. Ordinary market and limit orders
use the regular trading session. Set the order parameter
`extended_hours: true` on a DAY or GTC limit order to make it eligible for
pre-market, after-hours and eligible overnight execution.

The adapter maps native StopMarket, StopLimit, TrailingStopMarket, and
supported OTO/OCO/bracket order lists. Trailing offsets can use absolute
price or basis points. Opening auction orders (MOO and LOO) use a Market or
Limit order with `AtTheOpen` (`opg`). Closing auction orders (MOC and LOC)
use `AtTheClose` (`cls`). Immediate-fill orders use `Ioc` or `Fok`.
These time-in-force values depend on Alpaca account eligibility.

See [order types and time-in-force](https://docs.alpaca.markets/us/docs/orders-at-alpaca)
and [24/5 Trading](https://docs.alpaca.markets/us/docs/245-trading-for-trading-api)
for the broker's order and session restrictions.

For a locally emulated `STOP_LIMIT` or `TRAILING_STOP_LIMIT`, set
`tags=["ALPACA_EXTENDED_HOURS"]` when creating the order to enable extended
hours on the released limit order. With a persistent Nautilus cache, the tag
survives a restart before the trigger. Use the tag as the source of the
extended-hours setting for emulated orders because submit parameters are
lost on emulator restart. The tag conflicts with an explicit
`extended_hours: false` parameter. The released limit order must meet the
same Alpaca order type and time-in-force rules as a native limit order.

### Limit and stop price validation

Submission and replacement validate the actual decimal value before sending
the request. The same checks cover take-profit and stop-loss legs. The adapter
rejects invalid prices locally without rounding or fetching another quote.

| Field                               | Local check                                          |
| ----------------------------------- | ---------------------------------------------------- |
| Equity limit or stop below $1       | Positive, up to four decimal places                  |
| Equity limit or stop at or above $1 | Up to two decimal places                             |
| Single-leg option limit or stop     | Positive, up to two decimal places                   |
| SPX, SPXO and SPXW simple limit     | Multiples of $0.05 below $3 and $0.10 at or above $3 |
| Multi-leg net limit                 | Signed, nonzero, up to two decimal places            |

Alpaca determines additional [option quoting and order restrictions](https://alpaca.markets/support/options-pricing-increments-and-options-order-handling).
The Penny Program flag (`ppind`) describes quoting eligibility. It cannot
predict every accepted equity option limit. The [SPX specification](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications/)
applies to individual bids and offers. Instrument increments describe the
minimum granularity across bands.

Execution reports preserve price improvement, broker-calculated trailing
stops and fill averages independently of order increments. For example,
an equity buy limit of `100.01` can fill at `100.005`. A fill that exceeds
the model's representable precision returns a conversion error.

### Native order modification

Use the strategy's standard `modify_order` with the original client order ID.
Each amendment sends one `PATCH /v2/orders/{order_id}` to the current venue
order ID. The original session, time in force and option position intent are
preserved. Alpaca assigns a new venue order ID to a successful replacement.
When REST first confirms a replacement, `OrderUpdated.ts_event` uses the
successor's `updated_at`. For a multi-leg parent first accepted through REST,
`OrderAccepted.ts_event` uses `submitted_at`. Both use `created_at` when the
corresponding field is absent, as in order status reports. A private-stream
confirmation uses the stream event time. The emitter assigns `ts_init` locally.

A tracked strategy order receives one `OrderAccepted` across REST reconciliation,
private-stream updates and replacements. If the first execution notice is a fill,
acceptance precedes the fill. If the first confirmation for a standalone equity
or single-leg option order is a cancellation or expiry, the client first emits
`OrderAccepted` using `submitted_at`, falling back to `created_at`. A zero-fill
order closes immediately. Otherwise, the client recovers any missing executions
before delivering the terminal event. A later `pending_new` snapshot for the same
broker ID preserves the earlier acceptance. These rules also apply to standalone
orders that retain their original list ID after the local emulator releases them.

If a tracked multi-leg parent expires before the client sees an acknowledgement,
the client emits `OrderAccepted` once using `submitted_at` (or `created_at`),
then `OrderExpired` at the expiry event time. Late acknowledgements and repeated
expiries emit no further order events. A rejection alone emits only `OrderRejected`.

After confirmation, a delayed REST snapshot of the previous ID cannot change
the working order or its command target. Fills on a previous ID retain that
ID and reconcile against the same strategy order.

A LiveNode with an Alpaca execution client requires the default
`submission_recovery_policy = RetainUnresolved`. The builder rejects
`ResolveLocally` because a timed-out modification can leave a working broker
order under a new UUID. The execution policy applies to every client on the node.

| Working order                                                | Editable fields                                        |
| ------------------------------------------------------------ | ------------------------------------------------------ |
| Market, including MOO and MOC                                | Total quantity                                         |
| Limit, including LOO, LOC and eligible extended-hours orders | Total quantity, limit price                            |
| StopMarket                                                   | Total quantity, stop price before trigger              |
| StopLimit                                                    | Total quantity, limit price, stop price before trigger |
| Native TrailingStopMarket                                    | Total quantity                                         |
| One-lot option spread                                        | Parent net limit price                                 |

Quantity means the new total whole shares or contracts, including previous
fills. It must exceed the quantity already filled. The same mapping applies
to stock, ETF and single-leg options, including index options, for orders
supported by the instrument. Working bracket and OCO members use their own
broker order IDs. Alpaca determines whether the member, account, order state
and auction window allow the requested change.

For example, call `modify_order` with only `quantity` to resize a working
regular-hours market order before the open. The standard risk checks need a
market price. Alpaca can reject a replace while the order is still
`accepted` or `pending_new`. A pending replacement can also lose the race
to a fill of the original order. Follow the strategy's order events for the
outcome. Trail distance and time in force have no editable fields on the
standard Nautilus modification command.

See [Alpaca's replace endpoint](https://docs.alpaca.markets/us/reference/patchorderbyorderid-1).

### Cancel all orders

Use `strategy_only=True` to cancel only the calling strategy's orders. With
`strategy_only=False`, the selected Alpaca client takes a snapshot of matching
orders across strategies for its account, the instrument, and the optional
order side. **This includes imported manual orders owned by `EXTERNAL`.**
Orders outside the cache and orders submitted after the snapshot stay untouched.

The snapshot includes orders already dispatched to Alpaca, even before
`OrderSubmitted` reaches the cache. The client skips pending cancels and
sends an individual DELETE for each confirmed target. A delay or rejection
on one order does not block the others. The adapter never calls Alpaca's
account-wide cancel endpoint.

### Cancel during submission or replacement

Use the strategy's original client order ID. Alpaca sends one DELETE for a
confirmed working order. A cancel submitted during a local order submission
or replacement waits for the current broker UUID within the configured HTTP
timeout. On confirmed replacement it targets the successor. After a definite
replace rejection it can use the still-working predecessor. A terminal order
ends the wait, and a partial fill leaves any remaining quantity eligible
for cancellation. Only one replacement can be unresolved for a given order.
When the predecessor UUID and PATCH client order ID both match, the adapter
sets `OrderUpdated.causation_id` to the modify command ID. This lets LiveNode
settle the modification while continuing to check a concurrent cancellation.
REST and private-stream rejections settle only the matching replacement request.
A private-stream rejection that identifies only the predecessor leaves the
replacement pending until an attributable response or order update resolves it.

Single-order queries verify the returned broker UUID and instrument before attributing
the report to a local order. Each replacement hop must identify its predecessor and
successor and preserve the instrument and side.

Single-order queries retain a still-working predecessor report while the
successor is unconfirmed. If the current UUID and its replacement link do not
identify the successor, the query checks the `client_order_id` assigned to the
PATCH. A matching confirmed successor switches the UUID. A matching rejected
successor settles the modify as rejected and leaves the predecessor bound.
A missing successor leaves the modify unresolved. If neither order provides a
reliable status, the single-order probe returns an error so reconciliation
defers the decision. Only a lookup that finds no matching order and has no
pending replacement returns `Ok(None)`.

If the wait ends without a safe target, the strategy receives
`OrderCancelDenied` for the unsent command. An ambiguous result after sending
the DELETE is resolved by order updates or reconciliation. An HTTP 204
acknowledges the request. The broker's order status confirms cancellation.

If you cancel before the first `OrderAccepted`, a private update, order query
or reconnect can confirm acceptance while the cancel is still in flight.
`OrderAccepted` moves the order from `PENDING_CANCEL` to `ACCEPTED`. A subsequent
partial fill moves it to `PARTIALLY_FILLED`. A new cancel-all request can then
target the same order again. Wait for the cancellation outcome before retrying.

While an accepted order has a pending cancel, runtime order queries and
reconnects publish only new fills from a `PartiallyFilled` snapshot. The
intermediate status would stop LiveNode's cancel checks. Direct status
requests still return the broker's full report. If the checks time out,
LiveNode sends the strategy an `OrderCancelRejected` with `reconciliation=true`
and reason `INFLIGHT_TIMEOUT`. The order retains its fills and the broker
can still confirm cancellation later.

Alpaca manages the links between Bracket, OTO, and OCO orders. The client
reports each member's own fills and terminal status. Canceling one member
does not cause the client to send extra cancellations for its siblings.

### Single-leg options

Submit a single Market, Limit, StopMarket, or StopLimit order with DAY or GTC
time in force for a loaded equity, ETF, or supported index option instrument.
Index option orders execute during regular hours. Option stops use the broker's
default trigger. Quantity counts whole contracts.

For ordinary Limit orders in regular or extended hours, the adapter omits
`position_intent` by default so Alpaca can determine opening or closing from the
account's positions. A sell while flat may open a short subject to the account's
options permissions and collateral. Existing explicit opening intents are
supported when they match the order side.

Set `reduce_only=true` for a close-only order. The adapter sends
`buy_to_close` or `sell_to_close` for the corresponding side. An explicit closing
intent on a Limit order requires `reduce_only=true`. Market and stop orders
default to `buy_to_open` for buys and `sell_to_close`
for sells. An opening sell on these paths uses
`params={"position_intent": "sell_to_open"}`.

The adapter routes cancellation by Alpaca order ID and reconciles single-leg
option orders and FILL activities using the complete OCC symbol. Position reports
also include option positions.

Set `extended_hours: true` on DAY Limit orders for broker-enabled equity and
ETF option contracts. Check the Paper asset's `has_options_extended_hours`
attribute and the current [Alpaca options session rules](https://docs.alpaca.markets/us/docs/equity-options-eth)
before testing this route. For regular-hours Paper smoke tests, choose an
active non-0DTE contract with a fresh two-sided OPRA quote and no existing
position or orders.

```sh
cargo run -p nautilus-alpaca --features examples --example alpaca-paper-smoke -- --option OCC_SYMBOL --limit-round-trip
```

Use `--market-round-trip` for DAY Market orders and `--regular-limit PRICE`
for a passive DAY Limit cancellation. To verify acceptance and cancellation of
a passive regular-hours order, run
`--option OCC_SYMBOL --native-option-order limit|stop-market|stop-limit DAY|GTC`.
This check reports the broker order ID and verifies that the contract has no
position or working order at the end. The eligible morning session can use
`--extended-round-trip` or `--extended-limit PRICE`. Confirm both order
receipts and the final position in Paper after each round trip. For a
cash-secured put, use `--short-limit-round-trip` or
`--extended-short-round-trip` with `--option OCC_SYMBOL`. The smoke test caps
strike collateral at $2,000. The limit round trips let Alpaca infer the entry
intent and set reduce-only on the option exit.

### Multi-leg option orders

Use the same generic spread ID as other Nautilus spread adapters. Load both
the leg contracts and the spread definition before submitting an order. For a
vertical call spread, build the ID with the long leg at ratio `+1` and the
short leg at ratio `-1`.

```python
from nautilus_trader.model import new_generic_spread_id

spread_id = new_generic_spread_id([(long_leg.id, 1), (short_leg.id, -1)])
```

Request the spread through the strategy's instrument request or pass the leg
OCC symbols and `str(spread_id.symbol)` in the Alpaca data config's
`load_option_symbols`. Subscribe to the legs for quotes.

Submit one Limit DAY order on `spread_id`. The adapter supports one lot with
two to four option legs on the same underlying and requires Alpaca options
Level 3. Set `extended_hours: true` in the submit parameters to include
Alpaca's options morning or curb session on eligible equity or ETF
underlyings. Alpaca checks underlying and account eligibility against its
current list. Index spreads use regular hours, and their legs must share
the same expiration and settlement session.

By default a non-reduce-only order opens all legs. Set
`reduce_only=True` and reverse the side on the same spread ID to close them.
For example, a Buy at 0.47 limits the debit to 0.47 for a long call spread.
A reduce-only Sell at 0.35 limits the credit to at least 0.35. The adapter
translates the Sell limit to Alpaca's signed cash-flow price of -0.35.

For a one-lot roll, submit a Limit DAY order with `reduce_only=False`
and pass `leg_position_intents` in the submit parameters. For example, a Buy
on a spread with the old short leg at `+1` and the new leg at `-1` buys back
the old contract and sells the new contract.

```python
params = {
    "leg_position_intents": {
        "AAPL261218C00245000": "buy_to_close",
        "AAPL270115C00250000": "sell_to_open",
    },
}
self.submit_order(roll_order, params=params)
```

Use each exact OCC symbol once. Match the intent to the effective leg side
after applying the parent direction and signed ratio. A four-leg roll can
also include `sell_to_close` and `buy_to_open`. Only an order closing every leg
can use `reduce_only=True`, and all-close orders require it. The adapter rejects
incomplete maps, mismatched sides, a single parent `position_intent`, and
changes to leg intents on replacement. Each leg fill uses its own contract
and a venue order ID derived from the leg UUID, even if Alpaca returns the
legs in a different order.

The adapter submits one Alpaca `mleg` order and cancels it by parent UUID.
For a tracked combo, the client verifies all legs before publishing any fills.
It publishes each leg fill to update the option positions, then the net fill
to complete the parent. The same sequence applies when an order query or a
periodic check discovers the fill before the private stream. If reconciliation
already confirmed acceptance, the client publishes only the fills.

When an order list contains only a parent reference, the client fetches
the nested order by UUID. A periodic check reports an error if the filled
parent lacks any required leg details. An explicit order query can retry
up to three times for missing fill details once it identifies the spread
from the legs.

Startup reconciles leg positions by OCC symbol and can recover a working
parent through a strategy's [external order claim](#claiming-external-orders).
Use `modify_order` on the parent to change its net limit. The adapter
preserves leg ratios and the single-lot size. Alpaca may disable multi-leg
replacement for an account. Spread quotes are unavailable. See [Alpaca multi-leg orders](https://docs.alpaca.markets/us/docs/options-level-3-trading)
and [index options](https://docs.alpaca.markets/us/docs/index-options).

### Elite Smart Router

Select Elite Smart Router for your Alpaca trading account before using
VWAP, TWAP, or direct market access (DMA). Alpaca routes DMA orders through
DASH Financial Technologies to the specified exchange. See
[Alpaca Elite](https://alpaca.markets/elite) and the
[advanced orders guide](https://docs.alpaca.markets/us/docs/alpaca-elite-smart-router).

Pass `params["advanced_instructions"]` on a single whole-share US equity
Market or Limit order with DAY time in force. For example, submit an
existing DAY Limit order from a Python strategy with a VWAP participation
cap of 12.3%.

```python
self.submit_order(
    order,
    params={"advanced_instructions": {"algorithm": "VWAP", "max_percentage": "0.123"}},
)
```

- For VWAP and TWAP, set `algorithm` to `"VWAP"` or `"TWAP"`. Optional
  `start_time` and `end_time` are RFC 3339 timestamps within the same
  regular session. Set `max_percentage` to a decimal fraction between
  0 and 1, exclusive, with at most three decimal places.
- For DMA, set `algorithm` to `"DMA"` and `destination` to `"NYSE"`,
  `"NASDAQ"`, or `"ARCA"`. Pass optional `display_qty` inside
  `advanced_instructions` in increments of 100 shares. NASDAQ and ARCA
  accept the separate `extended_hours: true` parameter on DAY Limit orders
  for their pre-market and post-market sessions.

For VWAP or TWAP modifications, pass the complete instruction object to
`modify_order` together with a quantity or limit-price change. Omit the
object to preserve the existing instructions during a replacement. To
change a DMA order, cancel it and submit a new order.

Paper accepts the instruction field for submission and rejection checks.
Verification of algorithmic fills and exchange routing requires live execution.
Alpaca lists PVOL and Midpoint Peg as upcoming on its
[Elite feature table](https://alpaca.markets/elite).

An explicit VWAP or TWAP replacement must match the recorded original
algorithm. For restored orders, that record can be recovered from the
instruction object in the broker response when available.

## Execution reconciliation

Enable `LiveNode` startup reconciliation to restore Alpaca orders, executions,
and positions. Keep the same execution client name across restarts. If it
conflicts with a [cached execution-client origin](../concepts/execution/reconciliation.md#execution-client-origins),
the node stops during startup.

Set `LiveExecutionEngineConfig.reconciliation_instrument_ids`
to a list of exact instrument IDs such as `["AAPL.ALPACA", "SPY.ALPACA"]`.
An empty or omitted list includes all instruments. If the list contains only
other venues, the Alpaca client returns an empty startup snapshot without
requesting reports.

Each open or in-flight order in the startup reports needs a cached instrument
definition, including unclaimed external orders. If an order appears after
instrument discovery and its definition is missing, the node stops before
strategies start. The full error chain includes the broker order ID and
instrument ID, though Python's `run_async()` may show only the outer error.
Restart the node to repeat instrument discovery. Automatic reconnects of the
private WebSocket skip this step.

On shared accounts, use `reconciliation_instrument_ids` to limit this check.
The engine applies `filter_unclaimed_external_orders` and `filtered_client_order_ids`
after the adapter builds the snapshot, so those filters cannot bypass the check.

For closed orders and historical fills with missing definitions, the adapter
keeps the reports, warns once per affected instrument per snapshot, and marks
bounded history incomplete. The engine can skip records it cannot apply.

Alpaca still reads orders, fill activities, and positions in account-wide
batches. The client resolves [multi-leg order references](#report-windows-and-pagination)
while reading each page, then applies the instrument filter before recovering
missing orders and fills. The historical lookback bounds the activity query.
Startup also includes working orders submitted before the lookback.
After a successful position read, the client reports a flat position for each
previously open or traded contract or equity in scope that is absent from the
snapshot. This lets Nautilus recover offline closing fills and their realized
PnL on restart.

For an option spread, include the spread ID for the parent order and each
contract ID whose position you want to reconcile. Selecting a leg alone does
not select its parent. The startup filter leaves instrument discovery during
connection, private `trade_updates`, and reconnect recovery unchanged.

### Order replacements and linked orders

The first confirmed Alpaca UUID identifies the local order even if a later
update echoes a different `client_order_id`. A second UUID with the same
`client_order_id` needs a verified link to the order. This also applies after
the order closes. The private stream logs and skips conflicting updates.
Queries and reconciliation return an error on conflicting ownership.
New fills on a confirmed UUID after closure retain the local client order ID
and are delivered once through `FillReport`.

During a replacement, Alpaca can name a successor before it starts working.
Order queries keep the `pending_replace` original visible while the successor
is absent, `accepted`, or `pending_new`. A confirmed successor takes over even
if the original appears later in the response. Fills retain their execution UUID.
If the original is already `replaced` or absent and the successor remains
unconfirmed after private updates, `LiveNode` stops before strategies start
when the client tracks the order or a strategy [claims the instrument](#claiming-external-orders).
The error identifies the successor UUID and instrument. Other unresolved
replacements mark bounded history incomplete. Private-stream recovery retries
before resuming trading. A previously confirmed UUID can return to
`pending_new` during a session change without blocking recovery.

At startup, the adapter combines the REST snapshot with replacement outcomes
from the private stream. If the stream confirms A to B and then B to C while
REST still lists B as `pending_new`, only C remains active. A rejection leaves
the original available for cancellation or modification. While the outcome is pending, the adapter
imports the original terms as accepted or partially filled, with the actual
executions. If B already replaced A and is awaiting C, the adapter
restores A's fills under B and keeps their original execution UUIDs. A single
or bulk status query can confirm C as the new command target even when no
fills are missing. Until the replacement resolves, a strategy attempting
to modify or cancel that imported order receives `OrderModifyDenied` or
`OrderCancelDenied` without a broker request. The same restriction applies to
a cached original restored without a local modify command. Locally initiated
replacements keep the [existing cancel behavior](#cancel-during-submission-or-replacement).

Startup follows confirmed `replaces` and `replaced_by` links for standalone
equities, single-leg options, and Bracket and OCO members. Each member
retains its own execution history. For working orders, the client also
looks up predecessors that had no fills.
If the cache remembers A and Alpaca has replaced A with B and then C, the client
keeps the original strategy and client order ID. It restores B and C in order,
even when C has the same terms as A. Queries, modifications, and cancellations
use C. Late fills on A or B retain their execution UUID, and terminal updates
on those UUIDs cannot close C.

For a cached order, a replacement can already be closed when the client
connects. If REST history or the private stream first confirms the replacement
during startup reconciliation, the client applies each confirmed `OrderUpdated`
once, in order, before the engine reconciles the snapshot's fills. The strategy
sees the new UUID and quantity in `on_start` even if execution details still
lag the order status. Missing executions and the terminal state that depends
on them wait for actual fills. A confirmed replacement preserves a separate
pending cancellation.

The client reuses the working orders found during instrument discovery and
looks up missing links by UUID. When the engine imports a working replacement
or one with fills, it uses the current broker client order ID and retains the
verified UUIDs. For a closed replacement, the client fetches older order rows
only when needed to recover executions.

An unavailable historical record makes bounded history incomplete.
Conflicting owners or links fail reconciliation. An unconfirmed successor
cannot become the command target for a tracked order.

After a restart, the adapter uses the cached Bracket, OTO, or OCO order list to
identify active children that still lack a broker order ID. It requests the
parent once per group with `nested=true` and binds its legs to the original
strategy order IDs, including when the parent has already filled. Closed children
retain their cached broker IDs for late fills. An individual status query can
confirm a bound child's zero-fill cancellation using the order record alone.
If a known group's child cannot be identified, the child query returns an error.
The account snapshot returns confirmed orders and fills and marks its coverage incomplete.

### Fill recovery at startup

Open orders, order history, and `FILL` activities can reflect different points
in time. For the same broker UUID, the client prefers a terminal state, then
the higher cumulative fill, then the later broker update. A pending replacement
can already name its successor when the original order fills.

For orders with a known share or contract quantity, a higher `cum_qty` in a
`FILL` activity advances the order report's `filled_qty`. The client checks
for missing executions against the highest cumulative quantity for that UUID,
even if the last fill completes the order. Each execution contributes only
its own `qty` and price. Pending cancellations and modifications retain their
broker status. When a replacement fills before or during startup, its report
remains `FILLED`. The engine applies executions across the verified UUID
history to one order, preserving the UUID of each execution.

During startup, the client pairs private-stream fills with their order rows and
merges them with REST history by trade ID (broker order UUID and cumulative
filled quantity). This lets the engine apply a real fill before reconciling the
position that includes it. A queued or late copy of that fill goes through the
engine's report deduplication. New executions above the startup quantity follow
the normal live order path. The client keeps these cumulative quantities across
private WebSocket reconnects until a new startup snapshot succeeds or the
client disconnects.

Before reading positions, startup binds group members and checks each working
order's cumulative filled quantity against distinct executions in the cache,
REST history, and private stream. This includes a locally working order that
Alpaca already reports as closed. Startup also checks standalone orders and
confirmed replacements submitted and closed inside the lookback. This includes
replacements canceled or expired after a partial fill. If a fill in the
window identifies an older replacement that has since filled, expired, or
been canceled, startup checks the full chain for missing executions.
Cached trades count toward coverage and stay out of the returned fills.

For older standalone stock and single-leg option orders, a `FILL` activity in the
window also triggers this check if the order filled, was canceled, or expired
before startup. This includes claimed and unclaimed external orders. A final
private-stream fill or a `filled_at` timestamp during the snapshot also triggers
the check. After the final position read, startup checks late private-stream
fills that complete older standalone orders or confirmed replacements. These
checks exclude dollar-sized orders.

For a shortfall, startup queries `FILL` activities once per affected broker UUID
with bounded concurrency. This order-specific query can recover executions before
the lookback and advance a stale order report. Confirmed replacement rows split
the cumulative quantity by UUID, and each fill keeps the UUID where it executed.
Ordinary fill report requests continue to respect their time bounds.

If A fills one share and its replacement B fills one more before expiring,
B reports two shares filled. If only A's execution is visible, the client
queries B alone. The engine applies both executions to one order before
marking it expired. If A's fill is already in memory, only B's fill is
returned. A fully covered chain or a closed replacement with zero fills
needs no order-specific fill query.

If a history lookup fails, executions remain missing, or the adapter omits combo
leg activities, it preserves available reports and marks bounded history incomplete.
Conflicting order identities, instruments, or sides fail reconciliation.

For a replacement pending cancellation, the engine can match late executions
to the startup position correction only under the current broker UUID. If the
client cannot account for earlier executions after the order-specific reads
and private updates, startup stops before strategies run. The error identifies
the client order, current UUID, predecessor and missing quantity. Retry startup
when the activities are available. Missing executions on the current UUID can
still arrive after startup.

### Position snapshots and cost basis

If a new execution in scope arrives while the client reads positions, the client refreshes
positions once. An execution already in REST history needs no refresh. If both
reads overlap new executions or the private connection changes during the read,
startup reconciliation returns an error. The caller can retry with a fresh snapshot.
Alpaca supplies no position timestamp. Open and flat position reports share the
local time when the final position read returned. The mass status keeps the start
time of the whole read.

Alpaca uses a weighted average for intraday equity positions and compressed FIFO
for overnight holdings. Equity reports supply the broker average to establish a
position from flat. Existing positions retain their fill-based entry average
when Alpaca updates the cost basis overnight.

### External notional orders

On shared accounts, Alpaca can report an externally placed, dollar-sized stock
order with `notional` and `qty=null`. For a fully filled standalone order, the
adapter uses the broker's positive `filled_qty` as the total shares and preserves
fractional executions. If the final stream event covers only the last execution,
the adapter requests the order's `FILL` activities by UUID.

During startup reconciliation, `LiveNode` requires a known share quantity for
each active order in scope that the client tracks or a strategy claims.
A claim covers manual orders in the same stock. If the share quantity is
unknown, startup fails with the order UUID and instrument. Retry after the
order closes.

Otherwise, until the total is known, the adapter logs the UUID and omits the
order and its standalone executions. This includes orders canceled after a partial fill.
A single-order status query returns an error with that UUID. Startup still
reports other orders and broker positions, marking a bounded history incomplete
when executions were omitted. This recovery logic does not enable submitting
or replacing dollar-sized orders.

### Report windows and pagination

Startup and reconnect history use the last broker order ID on each full page to
continue, even when orders share a submission timestamp. Alpaca accepts time bounds
on the first request. On subsequent pages the adapter stops at the original
exclusive end time.

Alpaca Paper can list an `mleg` parent with empty `type` and `status` fields
and zero quantities even after a fill. The adapter fetches that order once by
UUID with `nested=true` and uses the returned parent and legs for reconciliation.

Fill reports include executions at both endpoints of the requested time window.
For each supplied bound, the adapter extends the Alpaca `FILL` activity query
outward by one millisecond and filters the returned executions by their
original `transaction_time`. This also applies to queries scoped by broker order ID.

Periodic open-order checks page through the current working orders without a
submission-time cutoff. When you explicitly request full order reports, Alpaca
only indexes submission time. The adapter pages through the requested scope
and retains closed orders by their last update time, including older orders
canceled or filled inside the inclusive report window. Full-history checks
can read additional pages on accounts with a long order history.

### Missing fills during trading

When a periodic check finds more filled quantity than the local order records,
the live node requests real `FILL` activities for the current broker order ID.
For a confirmed replacement, both bulk and single-order status queries also
check earlier UUIDs. The client uses the difference between successive cumulative
quantities to request activities only for predecessors with missing executions.
Each recovered fill keeps its original broker UUID and trade ID. A delayed
private-stream copy counts once. Modifications and cancellations still use the
current UUID.

If a history read fails, the client logs the failure and keeps the available
reports. The node defers status changes that depend on missing executions.
Recent order activity can defer the current UUID's fill query to a later check.
Independent fill report requests keep their order and time filters and publish
no order events.

The same fill check covers tracked standalone equities, single-leg options and
bound members of native Bracket, OTO and OCO orders. The client replays early
child updates once it can match the broker UUID to the local order.

On a healthy private stream, an order closes immediately when its real executions
cover the broker's cumulative filled quantity, including a zero-fill cancellation.
If a partial fill, final fill, cancellation, or expiry reveals a gap, the client
publishes available fills immediately and defers any terminal status. It queries
`FILL` activities only for broker order IDs with missing executions. An earlier
execution can therefore reach the strategy after a later one. Incoming stream
fills can close the gap while a read is in flight, including a late fill on a prior
replacement UUID. After 30 seconds, or on a permanent read error, the client logs
the order ID and missing quantity and stops polling that order. Later executions or
order reconciliation can still complete it. Other orders continue normally.

An ambiguous cancel response leaves the order outcome to venue evidence. A
`pending_new` submission receipt alone does not confirm acceptance. If an order
query or reconnect snapshot first confirms execution of a standalone equity
or single-leg option order, the client binds the broker order ID and publishes
acceptance before the fills.

On a connected client, order queries and private updates share one recovery
task per broker order ID. Repeated queries during recovery do not extend its
30-second deadline. After polling stops, a new order query can restart it.

During runtime reconciliation, a worker collects fill reports for a specific
equity or single-leg option, with or without a broker order ID. For a position
discrepancy, the worker filters account activities by instrument before looking
up each unbound broker order at most once per query. When the node accepts the
reports, it uses the latest order bindings to assign client order IDs. Canceling
the query or discarding its result leaves order state and private-stream fill
delivery unchanged. Fill queries for option spreads or without an instrument
filter run on the node thread.

The node also uses a worker for positions, bulk orders with resolved group
bindings, and status checks for bound equity and single-leg option orders.
It checks the current order identity before confirming replacements or
publishing recovered fills. Single-order status checks for unbound orders,
pending replacements, unresolved groups and option spreads run on the node thread.

### Private stream recovery

The execution client reauthenticates the private stream and takes over any
outstanding fill queries after a reconnect. It follows confirmed replacements in order
for standalone orders and bound group members. If an unconfirmed successor is still
`accepted`, `pending_new`, or `pending_replace`, the client keeps processing
private updates and retries the snapshot before resuming trading.

If a fill references an order not yet visible in REST, or a recovery read encounters a transient
HTTP or transport error, the client retries with capped exponential backoff from the original
lookback. If a tracked order or confirmed replacement reports more filled quantity than its
known executions, recovery publishes available fills and waits to apply the order status.
It uses the cumulative filled quantities on successive replacement rows to determine how much
executed under each UUID.
Only UUIDs with missing fills are queried. It retries within a 30-second
budget, and a matching stream fill can also complete coverage. If evidence
is still missing at the deadline, recovery fails with the outstanding order
IDs and quantities and the session stays unavailable for trading.

Private-stream updates continue during these reads and between retries. When an
option combo fill is missing leg details, the client requests the nested order up
to three times. Duplicate notifications share the pending lookup. Later updates
for the same parent wait in order, while unrelated executions can reach the
strategy. A complete stream fill can also supply the missing legs.

When a REST snapshot is ready, the client applies its available fills before
processing private updates already queued on the current connection. This keeps
earlier executions ahead of newer queued fills and lets the client identify
missing executions before it resumes trading.

Queued fills can close a gap at the recovery deadline or supply missing legs
when a required combo lookup times out or fails with a transient error.
Later arrivals do not extend this wait.

Changing connections discards outstanding reads. New submissions and modifications
resume once reconciliation completes on the current connection.

Calling `stop()`, `reset()`, or `dispose()` on a connected execution client
closes its private stream and stops its account, fee, and settlement tasks.
A subsequent `connect()` waits for those tasks to exit before opening a new
session. The same client retains order identities and previously seen trade IDs
across a stop or reset, so replayed fills are counted once.

### Claiming external orders

An order placed outside Nautilus is imported by the execution engine as an
external order. To claim external orders at startup, configure
`StrategyConfig.external_order_instrument_ids`. Native Rust strategies return
the list from the `Strategy::external_order_instrument_ids` hook. Set
`filter_unclaimed_external_orders` to omit orders without a strategy claim.
After import, a working equity or single-leg option order is tracked under its
assigned owner and current broker UUID. This includes standalone orders first
seen on the private stream as `pending_cancel`. The engine accepts the external
order for tracking and waits for confirmed executions and the cancellation outcome.

If the first private update for a standalone equity or single-leg option is a
cancellation or expiry after partial execution, the client keeps the closing
status while the engine imports the order. The strategy receives acceptance,
each distinct execution, then the cancellation or expiry. Reconnect recovery
uses fills from the current snapshot first. Only an imported order with a
remaining gap triggers an order-specific `FILL` query. Filtered orders do
not delay recovery.

On private-stream reconnect, the adapter looks up each tracked working order
missing from the recent order list by UUID. This recovers zero-fill cancellations
and expiries of orders submitted before the reconnect window.
A confirmed terminal order drops out of subsequent probes.
Ownership of previously cached Nautilus orders is preserved.

#### Option spread claims

With an empty cache, claim the complete spread ID (for example,
`external_order_instrument_ids=[spread_id]` for the [vertical spread](#multi-leg-option-orders)).
Alpaca records the direction and ratio of each leg. Exactly one orientation
of the spread must have a strategy owner. A claim covers every eligible
working parent for that spread in the account, including manually placed orders.

Startup reads nested open option orders when there are spread claims in scope. It can
recover a one-lot, unfilled Limit DAY parent with two to four qualified legs.
The recovered order keeps its broker client ID and venue UUID. The strategy
can cancel the parent or request a net limit change through the usual order
methods. The adapter reads the parent once after registration to catch updates
during startup, then follows private `trade_updates` and reconnect reconciliation.
This adds no periodic polling. Alpaca must report each leg's opening or closing
intent. With Alpaca's NETTING OMS, the strategy must explicitly claim each
closing leg instrument. Any open position on that leg in the account must
belong to the same strategy. An unresolved leg intent or claim fails
reconciliation with the parent and leg identifiers.

Parents outside this scope or with ambiguous ownership stay unmanaged. Broker positions
still report the individual legs selected for reconciliation.

To verify a dedicated working Paper vertical from an empty node, run the
following command with its original IDs and signed leg symbols. Once the
strategy verifies ownership, it requests cancellation of that exact UUID.

```bash
cargo run --locked -p nautilus-alpaca --features examples --example alpaca-paper-claim-spread -- TEST_CLIENT_ID BROKER_UUID POSITIVE_LEG_OCC NEGATIVE_LEG_OCC
```

## Account snapshots

The execution client reads `GET /v2/account` after subscribing to the private
stream, on `QueryAccount`, and during reconnect reconciliation. Order events
that can change cash or buying power also trigger a read. The first such event
starts a ten-second window. Additional events share the same read, including
events for orders placed outside Nautilus. If another event arrives during
the read, the next window starts when the read finishes. Transient errors retry
with backoff. An idle stream makes no periodic account requests.
Across all these paths, an older request cannot overwrite a newer published
snapshot. Use `QueryAccount` for an immediate read, including for changes
unrelated to orders.

Read `AccountState.info["equity"]` for the broker's net account equity, including marked positions.
The snapshot stores [Alpaca account fields](https://docs.alpaca.markets/us/reference/getaccount-1)
as decimal strings when available. These include cash, initial and maintenance margin, the
multiplier, and buying power for Regulation T, day trading, non-margin purchases, and options.

`AccountBalance.total` holds cash. The adapter caps `free` at both the reported non-margin
buying power and `effective_buying_power`, falling back to `buying_power` if the latter is absent.
On a margin account with a cash debit, any positive effective, non-margin, or options buying
power sets `free` to zero. The debit stays in `total` and in the signed difference
`locked = total - free`.
Orders with zero local initial margin can then reach Alpaca for a product-specific
buying power check. With no reported capacity, or on a cash account, the debit
also stays in `free`. Use the venue fields for product-specific buying power.
For margin accounts, the reported initial and maintenance requirements appear
as one USD account-wide `MarginBalance` when both values are available.

## Option settlement reconciliation

After connecting and after each successful private-stream recovery, the execution
client reads option settlement on a separate task. One Trading API query filters all
five activity types and follows the broker's page cursor. An empty window costs one
request. A cold start reads the previous seven days by posting time. Later reads
start seven days before the last completed read so delayed legs can match earlier
exercises or assignments. Use the historical report below for older data
or to audit while the connection is steady.

Subscribe to `data.AlpacaOptionSettlementUpdate` before connecting to receive the
activity evidence and settlement outcomes alongside the broker's current net
quantities for affected symbols and its reported USD cash. Read current quantities
from `positions`. The historical report computes `closing_position` from fills.
Zero quantity means the symbol was absent from a successful open-position
snapshot. The activity, position, and account endpoints are separate reads.
The current cash snapshot is the account total, while
`cash_by_currency` is the activity subtotal for the read window. Settlement evidence
is read-only and does not generate trades or balance adjustments.

An identical reread on the same running connection emits no new update. A late
delivery can revise an earlier unresolved outcome. A fresh client can replay the
same evidence. Consumers should upsert by environment, broker account ID, and
activity ID or replace overlapping snapshots without adding their totals. If a
required read fails, the client leaves the completed cutoff unchanged. Transient
failures retry the affected page, contract or account/position request within the
current connection.

### Historical audit

Run the read-only report for one Paper or Live account with a fixed RFC 3339
posting cutoff.

```sh
cargo run --locked -p nautilus-alpaca --example alpaca-option-lifecycle -- paper 2026-09-21T00:00:00Z
```

The report retrieves all available `OPEXP`, `OPEXC`, `OPASN`, `OPTRD` and
`OPCSH` history through the cutoff. When removals exist it also pages historical
`FILL` activities, retaining only fills for those contracts. This is an on-demand
audit. It does not run on the order path or change account balances or positions.

- `closing_position` is the signed end-of-day contract quantity reconstructed from
  available fills and executed removals through the activity's New York business date.
  A missing supporting fill gives `null`. Transfers, adjustments and missing history
  require separate evidence. Partial exercises can leave a nonzero position.
- The report links an exercise or assignment to a delivery only when both executed
  records share a unique broker group, date and currency. For standard stock and ETF
  options it verifies the historical contract's deliverable, signed share count,
  strike and posted cash. Missing terms, missing groups and ambiguous legs remain
  unresolved.
- For SPX-family index options it matches the cash leg by full contract symbol and
  direction. When Alpaca supplies an SPX settlement reference in the cash narrative,
  it also recomputes intrinsic value using the OCC strike, right, multiplier and removed
  contracts. With only a generic cash posting, the reference-based amount is `null`.
- Cash totals use each executed activity ID once, including unmatched deliverables.
  The JSON contains the evidence rows, their broker IDs and unmatched delivery IDs.
  Reports are replacement snapshots scoped to one account and environment. Rebuild
  after late postings and compare or replace overlapping snapshots without adding
  their totals together.

## Fee reconciliation

Use the Rust `execution::fees::request_fee_report` helper to read posted
Trading API `FEE` activities. The report returns one row per broker fee
activity ID and signed totals per currency. Fees with verified order and execution
IDs link to the corresponding broker fill activity, including option leg
fills. The report derives the Nautilus trade ID from each REST fill. A combo
leg can emit one aggregate event for several broker executions. Attribute
fees to the broker fills and roll them up once when reporting the combo.
Fees without either ID stay at the account level. A fee with a reference
that cannot be verified still contributes to the overall per-currency total.

Supply the fee creation-time window and a fill start time early enough to
include executions whose fees posted later. Use the activity ID to deduplicate
overlapping reports when persisting results. Apply these fees to gross P&L
reconstructed from fills. Broker account balances already include posted fees.
The execution client continues to report zero commission on live and recovered fills.
See [Alpaca account activities](https://docs.alpaca.markets/us/docs/account-activities).

The following command prints a read-only summary with the standard Paper credentials.

```sh
cargo run --locked -p nautilus-alpaca --example alpaca-fee-report -- \
    paper 2026-11-20T00:00:00Z 2026-11-26T00:00:00Z 2026-11-17T00:00:00Z
```

The example prints aggregate amounts and counts. Use `live` to read the production account
with the standard Live credentials.

### Incremental fee synchronization

Use `--sync START [INTERVAL_SECONDS]` to receive posted fees as they arrive.
The example writes one JSON object to stdout per completed poll, including the
Paper or Live environment, broker account ID, query upper bound (`through`),
and new or revised fee rows (`fees`).

```sh
cargo run --locked -p nautilus-alpaca --example alpaca-fee-report -- \
    paper --sync 2026-11-20T00:00:00Z
```

The example runs once by default. Append an interval in seconds (for example,
`900`) to keep polling. To use the native Rust execution client, set
`AlpacaExecutionClientConfig.fee_sync` to `AlpacaFeeSyncSettings { start, interval }`.
Subscribe to `data.AlpacaFeeSyncUpdate` before connecting to receive the
initial batch. The client publishes each subsequent successful poll, including
empty batches, and stops the worker on disconnect.

The first poll reads fees from `start`. Subsequent polls overlap by three days
of broker creation time. The worker reuses verified order and execution IDs.
It groups missing matches by order and looks up their fills by broker UUID.
A larger group of new orders shares a paginated fill scan starting seven days
before the fee window. Each poll reads all fee pages for its interval and
requests up to eight fill pages. An unresolved fee can arrive first as
`Unmatched` and later with its verified fill.
Account-level fees carry the original signed amount and require no fill lookup.

The worker keeps its checkpoint and matching state in memory. On restart it
replays from the configured start. When upgrading, remove the directory from
the configuration or command line. Existing journal files are no longer used.
The node's cache database does not automatically store these custom fee rows.
A subscriber that retains them should upsert by environment, broker account
ID, and fee activity ID and commit its checkpoint with the rows. When resuming
from a saved checkpoint, include the overlap and any older unresolved fees
in the replay range.
Use the windowed report above for a complete summary of a specified interval.

## Paper smoke test

Run the example from the repository root with [Paper credentials](#configuration).
The default mode streams data without submitting orders. The order checks below place
simulated orders in your Paper account.

The example uses SIP and BOATS by default. To stream IEX alone, append `-- --iex` to the first command.
Set both `ALPACA_MARKET_DATA_API_KEY` and `ALPACA_MARKET_DATA_API_SECRET`
to use a separate data subscription.

```sh
cargo run -p nautilus-alpaca --features examples --example alpaca-paper-smoke
cargo run -p nautilus-alpaca --features examples --example alpaca-paper-smoke -- --history 2026-11-16
```

The first command checks account connection and streams SPY quotes, trades and
bars. The second requests one trading day across all four sessions. Use
`--regular-limit PRICE` or `--extended-limit PRICE` for a one-share
submit-and-cancel test. During regular hours, use `--market-round-trip` or
`--limit-round-trip` for a one-share buy and sell using DAY orders. Run
`--extended-round-trip` (DAY) or `--extended-gtc-round-trip` (GTC) in the
pre-market, after-hours, or overnight session to test marketable limit orders
with extended hours enabled on both legs. These extended-hours modes use SPY
by default. Prefix the mode with `--symbol SYMBOL` to select another equity.
Begin each round trip with a flat position in that equity and verify both
terminal fills and the final position in Paper.

### Regular-session GTC orders

For a regular-session GTC round trip, run `--regular-gtc-round-trip`. The
example checks the Paper clock and calendar, including early closes, and
requires a flat SPY position with zero open SPY orders. It buys and sells one
share using GTC limits with `extended_hours=false`. It checks each native
client order ID against the Paper REST fill quantity, price, limit and session
timestamps, and checks the final position and open orders.

To verify regular GTC carryover, run `--hold-regular-gtc PRICE` during regular
hours with a positive limit below the SPY bid. Record the printed broker UUID,
client order ID, limit, creation time and zero-fill working status. On a later
New York trading date, run `--verify-regular-gtc UUID`. It checks the same
order is still working with zero fills, cancels it by UUID, and confirms
terminal cancellation and zero SPY position and open orders. Use
`--cancel-regular-gtc UUID` for early cleanup. Early cleanup leaves cross-date
verification pending. These checks use the Paper simulator.

### Extended hours and direct market access

For an Elite DMA submit-and-cancel check, use `--extended-dma-limit NASDAQ|ARCA PRICE`.
Choose a limit price below the current bid. The strategy submits a one-share DAY
buy with extended hours enabled, logs the destination and client order ID, and
requests cancellation on acceptance. For example, after building
`alpaca-paper-smoke`, the following commands select QQQ. Set `LIMIT_PRICE` to
your chosen resting price before running the DMA check.

```sh
target/debug/examples/alpaca-paper-smoke --symbol QQQ --extended-round-trip
target/debug/examples/alpaca-paper-smoke --symbol QQQ --extended-gtc-round-trip
target/debug/examples/alpaca-paper-smoke --symbol QQQ --extended-dma-limit NASDAQ "$LIMIT_PRICE"
```

To check carryover, use `--hold-limit DAY PRICE` during the overnight session
or `--hold-limit GTC PRICE` on the first trading date. Choose a resting buy
price below the current bid. The smoke strategy leaves one share open after
acceptance and prints the broker order UUID. Run `--verify-carryover DAY UUID`
in the following pre-market or `--verify-carryover GTC UUID` on a later trading
date. This checks the same unfilled order and confirms it cancels. Use
`--cancel-carryover UUID` to cancel the test order early.

`--advanced-checks` submits and cancels the stop, stop-limit, trailing-stop
and bracket smoke orders. `--suite PRICE` runs the regular limit, extended
round trip and advanced checks over one connection. Set `ALPACA_SMOKE_PROXY_URL`
when the connection requires an HTTP CONNECT proxy. The example uses the
Paper trading endpoint for all order operations.

### Advanced order execution checks

Build the native example and select one Paper case during a regular US equity
session with at least seven minutes remaining, or nine minutes for OCO.
The runner requires a flat SPY position and zero open SPY orders at the start,
checks the Paper clock and calendar, and uses fresh SIP market data. Each
step reconciles five minutes of history plus current working orders and positions.
Each order uses one SPY share. The OCO case establishes one long share before
submitting the two linked exits.

```sh
cargo build -p nautilus-alpaca --features examples --example alpaca-paper-smoke
target/debug/examples/alpaca-paper-smoke --advanced-order stop-limit
```

Cases are `stop-market`, `stop-limit`, `trailing-stop`, `bracket`, `oto`,
`oco`, `market-ioc`, `limit-ioc`, `market-fok`, and `limit-fok`. The runner
reports native order events and Paper REST status by client order ID and
broker UUID, including the broker child IDs for groups. Paper can cancel the
take-profit leg as it releases the stop, before the stop fills. The runner
checks both terminal outcomes before cleanup. A stop fill can establish
triggered execution with an unknown trigger time. The one-share
IOC cases cover full execution or immediate zero-fill cancellation.

The runner observes natural results before cleanup. An order that does not
reach its expected outcome before the deadline fails the check. Cleanup
cancels attributable Paper UUIDs, verifies their terminal status, and closes
an attributed remaining share with a native order. Each run prints its unique
order ID prefix for reconciliation if the broker result is inconclusive.

### Paper auction checks

Build the same example, then run the check for the corresponding auction during
the 30 minutes before it, with time to spare before Alpaca's 09:28 ET opening
cutoff or 15:50 ET closing cutoff. The runner checks the Alpaca calendar and
requires a full trading day and a flat AAPL position with no AAPL orders.

```sh
cargo build -p nautilus-alpaca --features examples --example alpaca-paper-smoke
python3 crates/adapters/alpaca/examples/paper_auction_check.py open
python3 crates/adapters/alpaca/examples/paper_auction_check.py close
```

Each run submits one-share AAPL market, marketable limit and resting limit orders
through the native strategy. It checks the native terminal events and Paper order
records, then closes the test fills. A manual cancellation does not pass the
resting-order check. Both phases use Paper execution and verify simulated fills.
