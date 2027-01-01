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

use std::collections::{BTreeMap, btree_map::Entry};

use anyhow::{Context, ensure};
use jiff::Timestamp;
use nautilus_common::messages::execution::GenerateOrderStatusReports;
use nautilus_core::{DurationNanos, Params, UUID4, UnixNanos};
use nautilus_model::{
    enums::{
        AccountType, AvgPxReconciliation, LiquiditySide, OrderSide, PositionSide,
        TrailingOffsetType, TriggerType,
    },
    events::AccountState,
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::time::sleep;

use super::{
    orders::{parse_order_status, parse_order_type, parse_time_in_force},
    recovery_backoff, retryable_recovery_error,
};
use crate::{
    http::{AlpacaHttpClient, PageTokens},
    option_provider::is_option_symbol,
    provider::instrument_id,
};

#[derive(Debug, Deserialize)]
struct Account {
    currency: String,
    cash: Decimal,
    equity: Option<Decimal>,
    portfolio_value: Option<Decimal>,
    buying_power: Option<Decimal>,
    effective_buying_power: Option<Decimal>,
    regt_buying_power: Option<Decimal>,
    daytrading_buying_power: Option<Decimal>,
    non_marginable_buying_power: Option<Decimal>,
    options_buying_power: Option<Decimal>,
    initial_margin: Option<Decimal>,
    maintenance_margin: Option<Decimal>,
    multiplier: Option<Decimal>,
}

impl Account {
    fn to_state(
        &self,
        account_id: AccountId,
        account_type: AccountType,
        ts: UnixNanos,
    ) -> anyhow::Result<AccountState> {
        let currency = Currency::USD();
        ensure!(
            self.currency == "USD",
            "Unsupported Alpaca account currency: {}",
            self.currency
        );

        let power = self.effective_buying_power.or(self.buying_power);
        let free = if self.cash < Decimal::ZERO
            && account_type == AccountType::Margin
            && [
                power,
                self.non_marginable_buying_power,
                self.options_buying_power,
            ]
            .into_iter()
            .flatten()
            .any(|available| available > Decimal::ZERO)
        {
            // A margin debit can coexist with broker credit. Zero free cash lets
            // the venue assess zero-margin orders while preserving the cash total.
            Decimal::ZERO
        } else {
            [self.non_marginable_buying_power, power]
                .into_iter()
                .flatten()
                .map(|available| available.max(Decimal::ZERO))
                .fold(self.cash, Decimal::min)
        };
        let balance = AccountBalance::from_total_and_free(self.cash, free, currency)?;

        let mut margins = Vec::new();
        if account_type == AccountType::Margin
            && let Some((initial, maintenance)) = self.initial_margin.zip(self.maintenance_margin)
        {
            margins.push(MarginBalance::new_checked(
                Money::from_decimal(initial, currency)?,
                Money::from_decimal(maintenance, currency)?,
                None,
            )?);
        }

        // Preserve exact venue values independently of local portfolio valuation and
        // the rounding required by Money. Omit fields the broker did not return.
        let info = [
            ("cash", Some(self.cash)),
            ("equity", self.equity.or(self.portfolio_value)),
            ("buying_power", self.buying_power),
            ("effective_buying_power", self.effective_buying_power),
            ("regt_buying_power", self.regt_buying_power),
            ("daytrading_buying_power", self.daytrading_buying_power),
            (
                "non_marginable_buying_power",
                self.non_marginable_buying_power,
            ),
            ("options_buying_power", self.options_buying_power),
            ("initial_margin", self.initial_margin),
            ("maintenance_margin", self.maintenance_margin),
            ("multiplier", self.multiplier),
        ]
        .into_iter()
        .filter_map(|(key, value)| Some((key.to_owned(), Value::String(value?.to_string()))))
        .collect();

        Ok(AccountState::new(
            account_id,
            account_type,
            vec![balance],
            margins,
            true,
            UUID4::new(),
            ts,
            ts,
            Some(currency),
        )
        .with_info(Some(Params::new(info))))
    }
}

pub(super) async fn account_state(
    http: &AlpacaHttpClient,
    account_id: AccountId,
    account_type: AccountType,
) -> anyhow::Result<AccountState> {
    let account: Account = http.get("/v2/account", &()).await?;
    account.to_state(account_id, account_type, super::now())
}

#[derive(Clone, Debug, Deserialize)]
#[serde(remote = "Self")]
pub(super) struct BrokerOrder {
    pub id: String,
    pub client_order_id: String,
    #[serde(default, deserialize_with = "string_or_empty")]
    pub symbol: String,
    #[serde(default, deserialize_with = "string_or_empty")]
    pub asset_class: String,
    pub order_class: Option<String>,
    pub position_intent: Option<String>,
    pub status: String,
    #[serde(default, deserialize_with = "string_or_empty")]
    pub side: String,
    #[serde(rename = "type", default, deserialize_with = "string_or_empty")]
    pub order_type: String,
    pub time_in_force: String,
    pub qty: Option<Decimal>,
    pub notional: Option<Decimal>,
    pub ratio_qty: Option<Decimal>,
    pub filled_qty: Decimal,
    pub filled_at: Option<String>,
    pub filled_avg_price: Option<Decimal>,
    pub limit_price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub trail_price: Option<Decimal>,
    pub trail_percent: Option<Decimal>,
    pub created_at: String,
    pub updated_at: Option<String>,
    pub submitted_at: Option<String>,
    pub replaced_by: Option<String>,
    pub replaces: Option<String>,
    pub legs: Option<Vec<Self>>,
    pub advanced_instructions: Option<Value>,
}

impl<'de> Deserialize<'de> for BrokerOrder {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::deserialize(deserializer)?
            .require_type()
            .map_err(serde::de::Error::custom)
    }
}

impl BrokerOrder {
    fn require_type(self) -> anyhow::Result<Self> {
        // Alpaca can omit the order type on individual legs
        ensure!(
            !self.order_type.is_empty() || self.is_combo_leg(),
            "Missing Alpaca order type"
        );
        Ok(self)
    }

    pub(super) fn is_combo(&self) -> bool {
        self.order_class.as_deref() == Some("mleg") && self.symbol.is_empty()
    }

    pub(super) fn is_filled_combo(&self) -> bool {
        self.status == "filled" && self.is_combo()
    }

    fn is_combo_reference(&self) -> bool {
        self.is_combo() && self.order_type.is_empty() && self.status.is_empty()
    }

    pub(super) fn matches_replacement(&self, predecessor: VenueOrderId, alias: &str) -> bool {
        self.replaces.as_deref() == Some(predecessor.as_str()) && self.client_order_id == alias
    }

    pub(super) fn links_to(&self, next: &Self) -> bool {
        self.replaced_by.as_deref() == Some(&next.id)
            && next.replaces.as_deref() == Some(&self.id)
            && self.same_product_and_side(next)
    }

    pub(super) fn same_product_and_side(&self, next: &Self) -> bool {
        if self.is_combo() || next.is_combo() {
            return self.is_combo()
                && next.is_combo()
                && self
                    .spread_ids()
                    .is_some_and(|ids| Some(ids) == next.spread_ids());
        }
        self.symbol == next.symbol && self.asset_class == next.asset_class && self.side == next.side
    }

    pub(super) fn is_combo_leg(&self) -> bool {
        self.order_class.as_deref() == Some("mleg") && !self.symbol.is_empty()
    }

    pub(super) fn is_working_combo(&self) -> bool {
        self.is_combo()
            && self.replaced_by.is_none()
            && matches!(
                self.status.as_str(),
                "new" | "accepted" | "accepted_for_bidding"
            )
            && self.filled_qty.is_zero()
    }

    pub(super) fn awaiting_replacement(&self) -> bool {
        self.status == "pending_replace" && self.supported()
    }

    pub(super) fn is_replacement_proposal(&self) -> bool {
        self.replaces.is_some()
            && matches!(
                self.status.as_str(),
                "accepted" | "pending_new" | "rejected"
            )
            && self.supported()
    }

    pub(super) fn is_working_replacement(&self) -> bool {
        !matches!(self.status.as_str(), "filled" | "canceled" | "expired")
            && self.supports_replacement_history()
    }

    pub(super) fn supports_replacement_history(&self) -> bool {
        // A pending amendment leaves the previous replacement in effect
        (self.is_simple() || matches!(self.order_class.as_deref(), Some("bracket" | "oco")))
            && self.supported()
            && (self.confirmed_predecessor().is_some()
                || (self.awaiting_replacement() && self.replaces.is_some()))
    }

    pub(super) fn confirmed_predecessor(&self) -> Option<&str> {
        let previous = self.replaces.as_deref()?;
        (self.replaced_by.is_none()
            && matches!(
                self.status.as_str(),
                "new"
                    | "partially_filled"
                    | "filled"
                    | "accepted_for_bidding"
                    | "done_for_day"
                    | "pending_cancel"
                    | "canceled"
                    | "expired"
            ))
        .then_some(previous)
    }

    fn submission_time(&self) -> anyhow::Result<Timestamp> {
        self.submitted_at
            .as_deref()
            .context("Missing Alpaca order submission time")?
            .parse()
            .context("Invalid Alpaca order submission time")
    }

    pub(super) fn accepted_time(&self) -> anyhow::Result<UnixNanos> {
        timestamp(self.submitted_at.as_deref().unwrap_or(&self.created_at))
    }

    pub(super) fn last_update_time(&self) -> anyhow::Result<UnixNanos> {
        timestamp(self.updated_at.as_deref().unwrap_or(&self.created_at))
    }

    pub(super) fn fill_timestamp(&self) -> anyhow::Result<UnixNanos> {
        timestamp(
            self.filled_at
                .as_deref()
                .context("Alpaca order missing fill timestamp")?,
        )
    }

    pub(super) fn to_report(
        &self,
        account_id: AccountId,
        client_order_id: Option<ClientOrderId>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        self.to_report_for(account_id, client_order_id, ts_init, None)
    }

    pub(super) fn to_report_for(
        &self,
        account_id: AccountId,
        client_order_id: Option<ClientOrderId>,
        ts_init: UnixNanos,
        combo: Option<super::combos::ComboIdentity>,
    ) -> anyhow::Result<OrderStatusReport> {
        let (instrument, side) = match combo {
            Some(combo) => (combo.instrument, combo.side),
            None => (instrument_id(&self.symbol)?, order_side(&self.side)?),
        };
        let native_price = |value| {
            if combo.is_some() {
                super::combos::cash_price(value, side)
            } else {
                value
            }
        };
        let ts_accepted = self.accepted_time()?;
        let ts_last = self.last_update_time()?;
        let mut report = OrderStatusReport::new(
            account_id,
            instrument,
            client_order_id,
            VenueOrderId::new_checked(&self.id)?,
            Some(side),
            parse_order_type(&self.order_type)?,
            parse_time_in_force(&self.time_in_force)?,
            parse_order_status(&self.status)?,
            quantity(
                self.base_quantity()
                    .with_context(|| format!("Alpaca order {} missing base quantity", self.id))?,
            )?,
            quantity(self.filled_qty)?,
            ts_accepted,
            ts_last,
            ts_init,
            None,
        )
        .with_reduce_only(
            combo.is_some_and(|combo| combo.reduce_only)
                || self.asset_class == "us_option"
                    && matches!(
                        self.position_intent.as_deref(),
                        Some("buy_to_close" | "sell_to_close")
                    ),
        );

        if let Some(limit) = self.limit_price {
            report = report.with_price(report_price(native_price(limit))?);
        }
        if let Some(price) = self.stop_price {
            let trigger = if self.asset_class == "us_option" {
                TriggerType::Default
            } else {
                TriggerType::LastPrice
            };
            report = report
                .with_trigger_price(report_price(price)?)
                .with_trigger_type(trigger);
        }
        if let Some(price) = self.filled_avg_price {
            report = report.with_avg_px(native_price(price));
        }
        if let Some(offset) = self.trail_price {
            report = report
                .with_trailing_offset(offset)
                .with_trailing_offset_type(TrailingOffsetType::Price);
        }
        if let Some(percent) = self.trail_percent {
            report = report
                .with_trailing_offset(percent * Decimal::from(100))
                .with_trailing_offset_type(TrailingOffsetType::BasisPoints);
        }
        Ok(report)
    }

    pub(super) fn report_client_id(
        &self,
        known: Option<ClientOrderId>,
    ) -> anyhow::Result<ClientOrderId> {
        known.map_or_else(|| self.client_id(), Ok)
    }

    pub(super) fn client_id(&self) -> anyhow::Result<ClientOrderId> {
        Ok(ClientOrderId::new_checked(&self.client_order_id)?)
    }

    pub(super) fn venue_id(&self) -> anyhow::Result<VenueOrderId> {
        Ok(VenueOrderId::new_checked(&self.id)?)
    }

    pub(super) fn is_simple(&self) -> bool {
        self.order_class
            .as_deref()
            .is_none_or(|class| matches!(class, "" | "simple"))
    }

    pub(super) fn is_notional(&self) -> bool {
        self.qty.is_none()
            && self.asset_class == "us_equity"
            && self.is_simple()
            && self.notional.is_some_and(|amount| amount > Decimal::ZERO)
    }

    // A cash amount has no fixed share count. Only a complete fill establishes it.
    fn base_quantity(&self) -> Option<Decimal> {
        self.qty.or_else(|| {
            (self.is_notional() && self.status == "filled" && self.filled_qty > Decimal::ZERO)
                .then_some(self.filled_qty)
        })
    }

    pub(super) fn unknown_notional_quantity(&self) -> bool {
        self.is_notional() && self.base_quantity().is_none()
    }

    pub(super) fn warn_unknown_quantity(&self) {
        if self.unknown_notional_quantity() {
            log::warn!(
                "Omitting Alpaca notional order {} and its executions: unknown share quantity (status {})",
                self.id,
                self.status
            );
        }
    }

    /// A repeated close cannot change the outcome while its executions are outstanding.
    pub(super) fn repeats_close(&self, first: &Self) -> bool {
        if !matches!(first.status.as_str(), "canceled" | "expired")
            || !matches!(self.status.as_str(), "canceled" | "expired")
        {
            return false;
        }
        if first.status != self.status {
            log::warn!(
                "Conflicting Alpaca close for {}: retaining {} over {}",
                self.id,
                first.status,
                self.status
            );
        }
        true
    }

    // A pending cancel only confirms acceptance when it includes executions
    pub(super) fn confirms_fill_or_close(&self) -> bool {
        self.is_simple()
            && self.replaces.is_none()
            && self.replaced_by.is_none()
            && (matches!(self.status.as_str(), "canceled" | "expired")
                || (self.filled_qty > Decimal::ZERO && self.status != "rejected"))
    }

    /// A group member has its own executions once its broker UUID is bound.
    pub(super) fn supports_fill_recovery(&self, bound: Option<VenueOrderId>) -> bool {
        let current = bound.is_some_and(|id| id.as_str() == self.id);
        let bound_member = current
            && self.asset_class == "us_equity"
            && matches!(self.order_class.as_deref(), Some("bracket" | "oto" | "oco"));

        // A filled original can still name an unconfirmed successor in replaced_by
        (self.is_simple() || bound_member)
            && (self.awaiting_replacement()
                || (current && self.status == "filled")
                || (self.replaced_by.is_none()
                    && (self.replaces.is_none() || self.confirmed_predecessor().is_some())))
    }

    pub(super) fn supported(&self) -> bool {
        match self.asset_class.as_str() {
            // A fill without a representable parent can create a synthetic external order.
            "us_equity" => {
                self.order_class.as_deref() != Some("mleg") && !self.unknown_notional_quantity()
            }
            "us_option" => {
                self.is_simple()
                    && is_option_symbol(&self.symbol)
                    && matches!(self.side.as_str(), "buy" | "sell")
            }
            _ => false,
        }
    }
}

fn string_or_empty<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Deserialize)]
pub(super) struct Position {
    pub symbol: String,
    asset_class: String,
    qty: Decimal,
    side: String,
    avg_entry_price: Decimal,
}

pub(super) async fn positions(http: &AlpacaHttpClient) -> anyhow::Result<Vec<Position>> {
    let mut positions: Vec<Position> = http.get("/v2/positions", &()).await?;
    positions.retain(|position| matches!(position.asset_class.as_str(), "us_equity" | "us_option"));
    Ok(positions)
}

pub(super) enum ReadRetry {
    Never,
    Once,
}

impl ReadRetry {
    pub(super) async fn run<T, F>(&mut self, read: impl Fn() -> F) -> anyhow::Result<T>
    where
        F: Future<Output = anyhow::Result<T>>,
    {
        match read().await {
            Err(error) if matches!(self, Self::Once) && retryable_recovery_error(&error) => {
                *self = Self::Never;
                log::debug!("Retrying Alpaca account discovery read: {error:#}");
                sleep(recovery_backoff()?.next_duration()).await;
                read().await
            }
            result => result,
        }
    }
}

impl Position {
    pub(super) fn signed_qty(&self) -> anyhow::Result<Decimal> {
        match self.side.as_str() {
            "long" => Ok(self.qty.abs()),
            "short" => Ok(-self.qty.abs()),
            other => anyhow::bail!("Unknown Alpaca position side {other}"),
        }
    }

    pub(super) fn to_report(
        &self,
        account_id: AccountId,
        ts_init: UnixNanos,
    ) -> anyhow::Result<PositionStatusReport> {
        let qty = self.signed_qty()?;
        let side = if self.side == "long" {
            PositionSide::Long
        } else {
            PositionSide::Short
        };
        let report = PositionStatusReport::new(
            account_id,
            instrument_id(&self.symbol)?,
            side,
            quantity(qty.abs())?,
            ts_init,
            ts_init,
            None,
            None,
            Some(self.avg_entry_price),
        );
        // Alpaca switches equity cost basis from intraday weighted average to compressed FIFO overnight.
        Ok(if self.asset_class == "us_equity" {
            report.with_avg_px_open_reconciliation(AvgPxReconciliation::OpeningOnly)
        } else {
            report
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(super) struct FillActivity {
    pub id: String,
    pub order_id: String,
    pub symbol: String,
    side: String,
    pub(super) qty: Decimal,
    pub(super) cum_qty: Decimal,
    price: Decimal,
    transaction_time: UnixNanos,
}

/// Cumulative quantity takes precedence over delivery and timestamp order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct FillProgress {
    pub cum_qty: Decimal,
    pub ts_event: UnixNanos,
}

impl FillActivity {
    pub(super) fn progress(&self) -> FillProgress {
        FillProgress {
            cum_qty: self.cum_qty,
            ts_event: self.transaction_time,
        }
    }

    pub(super) fn order_fill(
        &self,
        order: &BrokerOrder,
        account_id: AccountId,
        client_order_id: Option<ClientOrderId>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<FillReport> {
        ensure!(
            self.order_id == order.id
                && self.symbol == order.symbol
                && order_side(&self.side)? == order_side(&order.side)?,
            "Alpaca fill {} conflicts with order {}",
            self.id,
            order.id
        );
        self.to_report(account_id, client_order_id, ts_init)
    }

    pub(super) fn to_report(
        &self,
        account_id: AccountId,
        client_order_id: Option<ClientOrderId>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<FillReport> {
        let venue_order_id = VenueOrderId::new_checked(&self.order_id)?;
        Ok(FillReport::new(
            account_id,
            instrument_id(&self.symbol)?,
            venue_order_id,
            trade_id(venue_order_id, self.cum_qty)?,
            order_side(&self.side)?,
            quantity(self.qty)?,
            report_price(self.price)?,
            Money::zero(Currency::USD()),
            LiquiditySide::NoLiquiditySide,
            client_order_id,
            None,
            self.transaction_time,
            ts_init,
            None,
        ))
    }
}

pub(super) fn timestamp(value: &str) -> anyhow::Result<UnixNanos> {
    value
        .parse::<UnixNanos>()
        .map_err(|error| anyhow::anyhow!("Invalid Alpaca timestamp {value}: {error}"))
}

// Fills (including price improvement) and broker prices need not lie on the order grid.
// Explicit precision rejects unrepresentable prices instead of rounding them.
pub(super) fn report_price(value: Decimal) -> anyhow::Result<Price> {
    let value = value.normalize();
    Ok(Price::from_decimal_dp(value, value.scale() as u8)?)
}

pub(super) fn quantity(value: Decimal) -> anyhow::Result<Quantity> {
    Ok(Quantity::from_decimal(value.normalize())?)
}

pub(super) fn order_side(side: &str) -> anyhow::Result<OrderSide> {
    match side {
        "buy" => Ok(OrderSide::Buy),
        "sell" | "sell_short" => Ok(OrderSide::Sell),
        _ => anyhow::bail!("Unknown Alpaca order side {side}"),
    }
}

/// Use the same identity for the WebSocket update and REST activity. Alpaca reports
/// the cumulative quantity on both and uses a distinct venue ID for each replacement.
pub(super) fn trade_id(venue_id: VenueOrderId, cumulative: Decimal) -> anyhow::Result<TradeId> {
    let key = format!("{}:{}", venue_id.as_str(), cumulative.normalize());
    let digest = blake3::hash(key.as_bytes()).to_hex();
    Ok(TradeId::new_checked(&digest.as_str()[..32])?)
}

#[derive(Debug, Serialize)]
struct OrdersQuery<'a> {
    status: &'a str,
    asset_class: &'a str,
    limit: u16,
    direction: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    nested: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    until: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after_order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    symbols: Option<String>,
}

fn next_page_id<T>(page: &[T], limit: u16, id: impl FnOnce(&T) -> &str) -> Option<String> {
    page.last()
        .filter(|_| page.len() == usize::from(limit))
        .map(|row| id(row).to_owned())
}

pub(super) async fn nested_account_orders(
    http: &AlpacaHttpClient,
    open_only: bool,
    options_only: bool,
) -> anyhow::Result<Vec<BrokerOrder>> {
    let query = OrdersQuery {
        status: if open_only { "open" } else { "all" },
        asset_class: if options_only {
            "us_option"
        } else {
            "us_equity,us_option"
        },
        limit: 500,
        direction: "asc",
        nested: Some(true),
        after: None,
        until: None,
        after_order_id: None,
        symbols: None,
    };
    fetch_orders(http, query, ReadRetry::Never, |order| {
        Ok(!options_only || order.is_combo())
    })
    .await
}

pub(super) async fn open_orders_for_discovery(
    http: &AlpacaHttpClient,
) -> anyhow::Result<Vec<BrokerOrder>> {
    query_orders(http, None, true, None, None, ReadRetry::Once, |_| Ok(true)).await
}

pub(super) async fn orders(
    http: &AlpacaHttpClient,
    instrument: Option<InstrumentId>,
    open_only: bool,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<Vec<BrokerOrder>> {
    query_orders(
        http,
        instrument,
        open_only,
        start,
        end,
        ReadRetry::Never,
        |_| Ok(true),
    )
    .await
}

pub(super) async fn orders_for_status_reports(
    http: &AlpacaHttpClient,
    cmd: &GenerateOrderStatusReports,
    is_current: impl Fn(VenueOrderId) -> bool,
) -> anyhow::Result<Vec<BrokerOrder>> {
    // Alpaca's after/until bound submission, not the last update. An old GTC
    // can still be working, or may have just closed inside the requested window.
    let in_window = |order: &BrokerOrder| -> anyhow::Result<bool> {
        let Ok(status) = parse_order_status(&order.status) else {
            // Report conversion validates the status of supported orders.
            return Ok(true);
        };
        if cmd.open_only {
            return Ok(status.is_open() || status.is_inflight());
        }
        if !status.is_closed() || (cmd.start.is_none() && cmd.end.is_none()) {
            return Ok(true);
        }
        let last = order.last_update_time()?;
        Ok(cmd.start.is_none_or(|start| last >= start) && cmd.end.is_none_or(|end| last <= end))
    };
    // Keep successors across pages even when their closure falls outside the window.
    let rows = query_orders(
        http,
        cmd.instrument_id,
        cmd.open_only,
        None,
        None,
        ReadRetry::Never,
        |row| Ok(row.replaces.is_some() || in_window(row)?),
    )
    .await?;
    let hidden = super::replacements::hidden_orders(&rows, is_current)?;
    let mut reports = Vec::new();
    for row in rows {
        if !hidden.contains(&row.id) && (row.replaces.is_none() || in_window(&row)?) {
            reports.push(row);
        }
    }
    Ok(reports)
}

async fn query_orders(
    http: &AlpacaHttpClient,
    instrument: Option<InstrumentId>,
    open_only: bool,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    retry: ReadRetry,
    keep: impl Fn(&BrokerOrder) -> anyhow::Result<bool>,
) -> anyhow::Result<Vec<BrokerOrder>> {
    let combo = instrument.is_some_and(crate::option_spread::is_spread);
    let option = combo || instrument.is_some_and(|id| is_option_symbol(id.symbol.as_str()));
    let query = OrdersQuery {
        status: if open_only { "open" } else { "all" },
        asset_class: match (instrument, option) {
            (None, _) => "us_equity,us_option",
            (Some(_), true) => "us_option",
            _ => "us_equity",
        },
        limit: 500,
        direction: "asc",
        nested: combo.then_some(true),
        after: start.map(|ts| ts.to_datetime_utc()),
        until: end.map(|ts| ts.to_datetime_utc()),
        after_order_id: None,
        // The options endpoint may interpret symbols as underliers. Match the
        // complete contract symbol after pagination.
        symbols: instrument
            .filter(|_| !option)
            .map(|id| id.symbol.to_string()),
    };
    fetch_orders(http, query, retry, |order| {
        let matches_instrument = match instrument {
            Some(_) if combo => order.is_combo(),
            Some(id) => order.symbol == id.symbol.as_str(),
            None => true,
        };
        Ok(matches_instrument && keep(order)?)
    })
    .await
}

// Defer type validation only for list entries, where Paper can return an mleg parent by ID
#[derive(Deserialize)]
struct ListedOrder(#[serde(with = "BrokerOrder")] BrokerOrder);

async fn fetch_orders(
    http: &AlpacaHttpClient,
    mut query: OrdersQuery<'_>,
    mut retry: ReadRetry,
    keep: impl Fn(&BrokerOrder) -> anyhow::Result<bool>,
) -> anyhow::Result<Vec<BrokerOrder>> {
    let mut result = Vec::new();
    let mut seen = PageTokens::default();
    let end = query.until;
    loop {
        let page: Vec<ListedOrder> = retry.run(|| http.get("/v2/orders", &query)).await?;
        let next = next_page_id(&page, query.limit, |ListedOrder(order)| &order.id);
        let local_end = end.filter(|_| query.after_order_id.is_some());

        for ListedOrder(order) in page {
            let order = if order.is_combo_reference() {
                Box::pin(exact_order(http, order.venue_id()?)).await?
            } else {
                order.require_type()?
            };

            // Alpaca forbids time bounds alongside an order ID cursor. Later pages
            // are ascending, so the first order at the exclusive end closes the window.
            if let Some(end) = local_end
                && order.submission_time()? >= end
            {
                return Ok(result);
            }
            if keep(&order)? {
                result.push(order);
            }
        }
        let Some(cursor) = next else {
            return Ok(result);
        };
        seen.check(&cursor, "orders")?;
        query.after_order_id = Some(cursor);
        query.after = None;
        query.until = None;
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct ActivitiesQuery {
    direction: &'static str,
    page_size: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) activity_types: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    until: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    page_token: Option<String>,
    #[serde(skip)]
    seen: PageTokens,
}

impl ActivitiesQuery {
    pub(super) fn new(
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        order_id: Option<String>,
    ) -> Self {
        Self {
            direction: "asc",
            page_size: 100,
            activity_types: None,
            after: start.map(|ts| ts.to_datetime_utc().to_string()),
            until: end.map(|ts| ts.to_datetime_utc().to_string()),
            order_id,
            page_token: None,
            seen: PageTokens::default(),
        }
    }

    /// Returns one page and whether another page is required. Time bounds and filters
    /// stay fixed while following the venue's opaque cursor, including across polls.
    pub(super) async fn next_page<T: DeserializeOwned>(
        &mut self,
        http: &AlpacaHttpClient,
        activity_type: &str,
        id: impl FnOnce(&T) -> &str,
    ) -> anyhow::Result<(Vec<T>, bool)> {
        let path = format!("/v2/account/activities/{activity_type}");
        let page: Vec<T> = http.get(&path, self).await?;
        let more = self.advance(&page, id, activity_type)?;
        Ok((page, more))
    }

    pub(super) fn advance<T>(
        &mut self,
        page: &[T],
        id: impl FnOnce(&T) -> &str,
        activity_type: &str,
    ) -> anyhow::Result<bool> {
        let next = next_page_id(page, self.page_size, id);
        if let Some(cursor) = &next {
            self.seen
                .check(cursor, &format!("{activity_type} activities"))?;
        }
        let more = next.is_some();
        self.page_token = next;
        Ok(more)
    }
}

pub(super) fn unique_activities<T: Eq>(
    activities: impl IntoIterator<Item = T>,
    id: impl Fn(&T) -> &str,
    kind: &str,
) -> anyhow::Result<BTreeMap<String, T>> {
    let mut unique = BTreeMap::new();
    for activity in activities {
        let id = id(&activity);
        ensure!(
            !id.trim().is_empty(),
            "Alpaca {kind} activity has an empty ID"
        );
        match unique.entry(id.to_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(activity);
            }
            Entry::Occupied(entry) => {
                ensure!(
                    entry.get() == &activity,
                    "Conflicting Alpaca {kind} activity for the same ID"
                );
            }
        }
    }
    Ok(unique)
}

pub(super) async fn fills(
    http: &AlpacaHttpClient,
    order_id: Option<VenueOrderId>,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<Vec<FillActivity>> {
    // Paper activity bounds can omit fills at the exact execution timestamp.
    const MARGIN: DurationNanos = DurationNanos::from_millis(1);
    let query = ActivitiesQuery::new(
        start.map(|ts| ts.saturating_sub(MARGIN)),
        end.map(|ts| ts.saturating_add(MARGIN)),
        order_id.map(|id| id.to_string()),
    );
    let mut fills = fill_activities(http, query).await?;
    if start.is_some() || end.is_some() {
        fills.retain(|fill| fill_in_window(fill.transaction_time, start, end));
    }
    Ok(fills)
}

pub(super) async fn fill_activities(
    http: &AlpacaHttpClient,
    mut query: ActivitiesQuery,
) -> anyhow::Result<Vec<FillActivity>> {
    let mut result = Vec::new();
    loop {
        let (page, more) = query
            .next_page(http, "FILL", |fill: &FillActivity| &fill.id)
            .await?;
        result.extend(page);
        if !more {
            return Ok(result);
        }
    }
}

pub(super) fn fill_in_window(
    ts: UnixNanos,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> bool {
    start.is_none_or(|start| ts >= start) && end.is_none_or(|end| ts <= end)
}

pub(super) async fn exact_order(
    http: &AlpacaHttpClient,
    venue_id: VenueOrderId,
) -> anyhow::Result<BrokerOrder> {
    let order: BrokerOrder = http
        .get(&format!("/v2/orders/{venue_id}"), &[("nested", "true")])
        .await?;
    ensure!(
        order.id == venue_id.as_str(),
        "Alpaca order lookup for {venue_id} returned {}",
        order.id
    );
    Ok(order)
}

pub(super) async fn order(
    http: &AlpacaHttpClient,
    client_order_id: Option<ClientOrderId>,
    venue_id: Option<VenueOrderId>,
) -> anyhow::Result<Option<BrokerOrder>> {
    Ok(
        super::replacements::lookup(http, client_order_id, venue_id, None)
            .await?
            .map(|chain| chain.current),
    )
}

pub(super) async fn find_order(
    http: &AlpacaHttpClient,
    client_order_id: Option<&str>,
    venue_id: Option<VenueOrderId>,
) -> anyhow::Result<Option<BrokerOrder>> {
    let response = if let Some(venue_id) = venue_id {
        exact_order(http, venue_id).await
    } else if let Some(client_order_id) = client_order_id {
        http.get(
            "/v2/orders:by_client_order_id",
            &[
                ("client_order_id", client_order_id.to_owned()),
                ("nested", "true".to_owned()),
            ],
        )
        .await
    } else {
        anyhow::bail!("Alpaca order query requires a venue order ID or client order ID");
    };
    match response {
        Ok(order) => Ok(Some(order)),
        Err(error)
            if error
                .downcast_ref::<crate::http::AlpacaApiError>()
                .is_some_and(|e| e.status == 404) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
