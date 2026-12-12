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

//! Encodes native option combos and maps Alpaca parent/leg executions.

use anyhow::{Context, ensure};
use nautilus_common::cache::Cache;
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderType, TimeInForce},
    events::{OrderDeniedReason, OrderFilled},
    identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId, new_generic_spread_id},
    orders::{Order, OrderAny},
    reports::FillReport,
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use super::{
    advanced::AdvancedInstructions,
    reports::{BrokerOrder, order_side, quantity, report_price, timestamp, trade_id},
};
use crate::{option_spread, provider::instrument_id};

#[derive(Clone, Copy, Debug)]
pub(super) struct ComboIdentity {
    pub instrument: InstrumentId,
    pub side: OrderSide,
    pub reduce_only: bool,
}

impl From<&OrderAny> for ComboIdentity {
    fn from(order: &OrderAny) -> Self {
        Self {
            instrument: order.instrument_id(),
            side: order.order_side(),
            reduce_only: order.is_reduce_only(),
        }
    }
}

fn leg_intents(side: OrderSide) -> (&'static str, &'static str) {
    match side {
        OrderSide::Buy => ("buy_to_open", "buy_to_close"),
        OrderSide::Sell => ("sell_to_open", "sell_to_close"),
    }
}

/// Only working parents that can subsequently use the native one-lot execution path.
/// Alpaca's leg sides describe the transaction. Either orientation can name the spread.
pub(super) fn claimed_parent(order: &BrokerOrder, cache: &Cache) -> Option<ComboIdentity> {
    if !order.is_working_combo()
        || order.order_type != "limit"
        || order.time_in_force != "day"
        || order.qty != Some(Decimal::ONE)
        || order.limit_price?.is_zero()
    {
        return None;
    }
    let legs = order.legs.as_deref()?;
    if !(2..=4).contains(&legs.len()) {
        return None;
    }
    let (buy, sell) = order.spread_ids()?;
    let mut reduce_only = true;
    for (index, leg) in legs.iter().enumerate() {
        let ratio = leg.ratio_qty.or(leg.qty)?;
        if leg.asset_class != "us_option"
            || !crate::option_provider::is_option_symbol(&leg.symbol)
            || leg.qty.is_some_and(|qty| qty != ratio)
            || !leg.filled_qty.is_zero()
            || leg.id.is_empty()
            || leg.id == order.id
            || legs[..index].iter().any(|other| other.id == leg.id)
        {
            return None;
        }
        let (open, close) = leg_intents(order_side(&leg.side).ok()?);
        match leg.position_intent.as_deref() {
            Some(intent) if intent == close => {}
            Some(intent) if intent != open => return None,
            _ => reduce_only = false,
        }
    }
    let (instrument, side) = match (
        cache.external_order_claim(&buy),
        cache.external_order_claim(&sell),
    ) {
        (Some(_), None) => (buy, OrderSide::Buy),
        (None, Some(_)) => (sell, OrderSide::Sell),
        _ => return None,
    };
    option_spread::legs(instrument).ok()?;
    Some(ComboIdentity {
        instrument,
        side,
        reduce_only,
    })
}

impl BrokerOrder {
    /// The same transaction legs can describe buying a spread or selling its inverse.
    pub(super) fn spread_ids(&self) -> Option<(InstrumentId, InstrumentId)> {
        let legs = self.legs.as_deref()?;
        let mut ratios = Vec::with_capacity(legs.len());
        for leg in legs {
            let ratio = leg.ratio_qty.or(leg.qty)?;
            let magnitude = i32::try_from(ratio).ok()?;
            if magnitude <= 0 || ratio != Decimal::from(magnitude) {
                return None;
            }
            let signed = match order_side(&leg.side).ok()? {
                OrderSide::Buy => magnitude,
                OrderSide::Sell => -magnitude,
            };
            ratios.push((instrument_id(&leg.symbol).ok()?, i64::from(signed)));
        }
        let buy = new_generic_spread_id(&ratios).ok()?;
        for (_, ratio) in &mut ratios {
            *ratio = -*ratio;
        }
        Some((buy, new_generic_spread_id(&ratios).ok()?))
    }
}

/// Closing legs use the claimed strategy's positions when the engine books their fills.
pub(super) fn validate_closing_leg_claims(
    order: &BrokerOrder,
    spread: InstrumentId,
    account_id: AccountId,
    cache: &Cache,
) -> anyhow::Result<()> {
    let owner = cache.external_order_claim(&spread);
    for leg in order.legs.iter().flatten() {
        match leg.position_intent.as_deref() {
            Some("buy_to_open" | "sell_to_open") => continue,
            Some("buy_to_close" | "sell_to_close") => (),
            _ => anyhow::bail!(
                "Alpaca open combo {} did not report the position intent of leg {}",
                order.id,
                leg.symbol,
            ),
        }
        let instrument = instrument_id(&leg.symbol)?;
        ensure!(
            owner.is_some()
                && cache.external_order_claim(&instrument) == owner
                && cache
                    .positions_open_refs(None, Some(&instrument), None, Some(&account_id), None)
                    .iter()
                    .all(|position| Some(position.strategy_id) == owner),
            "Alpaca open combo {} cannot claim closing leg {instrument}: it must be claimed by the spread's strategy and have no open position owned by another strategy",
            order.id,
        );
    }
    Ok(())
}

pub(super) fn cash_price(value: Decimal, side: OrderSide) -> Decimal {
    if side == OrderSide::Sell {
        -value
    } else {
        value
    }
}

pub(super) fn limit_price(price: Price, side: OrderSide) -> anyhow::Result<Decimal> {
    let net = cash_price(price.as_decimal(), side);
    ensure!(
        !net.is_zero(),
        "Alpaca option combo net limit must be nonzero"
    );
    ensure!(
        net.normalize().scale() <= 2,
        "Alpaca option combo net limit {net} exceeds 2 decimal places"
    );
    Ok(net)
}

pub(super) fn request(
    order: &OrderAny,
    legs: &[(InstrumentId, i64)],
    params: Option<&Params>,
    extended: bool,
) -> anyhow::Result<Value> {
    ensure!(
        order.order_type() == OrderType::Limit,
        OrderDeniedReason::UnsupportedOrderType {
            order_type: order.order_type()
        },
    );
    ensure!(
        order.time_in_force() == TimeInForce::Day,
        "Alpaca option combos require DAY time in force",
    );
    ensure!(
        order.quantity() == Quantity::from(1)
            && !order.is_quote_quantity()
            && !order.is_post_only()
            && order.display_qty().is_none()
            && order.contingency_type().is_none()
            && order.parent_order_id().is_none(),
        "Alpaca combo execution requires a standalone, one-lot order",
    );
    ensure!(
        AdvancedInstructions::from_params(params)?.is_none(),
        "Alpaca option combos do not support equity routing instructions",
    );
    ensure!(
        !params.is_some_and(|p| p.contains_key("position_intent")),
        "Alpaca combos take leg_position_intents instead of a single position_intent",
    );
    let intents = params
        .and_then(|p| p.get("leg_position_intents"))
        .map(|value| {
            value.as_object().filter(|m| m.len() == legs.len()).context(
                "Alpaca leg_position_intents must map every OCC symbol to exactly one intent",
            )
        })
        .transpose()?;
    let limit = order
        .price()
        .context("Alpaca combo missing a net limit price")?;
    let limit = limit_price(limit, order.order_side())?;
    let mut wire_legs = Vec::with_capacity(legs.len());
    let mut all_closing = true;
    for (id, ratio) in legs {
        let side = if *ratio > 0 {
            order.order_side()
        } else {
            order.order_side().opposite()
        };
        let (open, close) = leg_intents(side);
        let symbol = id.symbol.as_str();
        // Generic spread IDs sort the legs, so match each instruction by contract
        let intent = match intents {
            Some(map) => map.get(symbol).and_then(Value::as_str).with_context(|| {
                format!("Alpaca leg_position_intents requires a string for {symbol}")
            })?,
            None if order.is_reduce_only() => close,
            None => open,
        };
        ensure!(
            intent == open || intent == close,
            "Alpaca leg {symbol} requires {open} or {close}"
        );
        all_closing &= intent == close;
        wire_legs.push(json!({
            "symbol": symbol,
            "ratio_qty": ratio.unsigned_abs().to_string(),
            "side": if side == OrderSide::Buy { "buy" } else { "sell" },
            "position_intent": intent,
        }));
    }
    ensure!(
        all_closing == order.is_reduce_only(),
        "Alpaca combo reduce_only must be true exactly when every leg closes",
    );
    let mut request = json!({
        "order_class": "mleg",
        "type": "limit",
        "time_in_force": "day",
        "qty": "1",
        "limit_price": limit.normalize().to_string(),
        "client_order_id": order.client_order_id().as_str(),
        "legs": wire_legs,
    });
    if extended {
        request["extended_hours"] = json!(true);
    }
    Ok(request)
}

#[derive(Debug, thiserror::Error)]
#[error("Incomplete Alpaca combo fill")]
pub(super) struct IncompleteFill;

pub(super) fn parent_fill(
    broker: &BrokerOrder,
    order: &OrderAny,
    account_id: AccountId,
    ts_init: UnixNanos,
) -> anyhow::Result<FillReport> {
    ensure!(
        broker.filled_qty == Decimal::ONE && order.quantity() == Quantity::from(1),
        "Expected one filled Alpaca combo lot",
    );
    let venue_id = broker.venue_id()?;
    let price = broker
        .filled_avg_price
        .context("Alpaca combo missing net fill price")?;
    Ok(FillReport::new(
        account_id,
        order.instrument_id(),
        venue_id,
        trade_id(venue_id, broker.filled_qty)?,
        order.order_side(),
        Quantity::from(1),
        report_price(cash_price(price, order.order_side()))?,
        Money::zero(Currency::USD()),
        LiquiditySide::NoLiquiditySide,
        Some(order.client_order_id()),
        None,
        broker.fill_timestamp()?,
        ts_init,
        None,
    ))
}

pub(super) fn leg_fills(
    broker: &BrokerOrder,
    order: &OrderAny,
    account_id: AccountId,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<OrderFilled>> {
    let legs = option_spread::legs(order.instrument_id())?;
    let snapshots = broker
        .legs
        .as_deref()
        .context("Alpaca combo missing leg snapshots")?;
    ensure!(
        snapshots.len() == legs.len(),
        "Alpaca combo leg count mismatch"
    );
    legs.into_iter()
        .map(|(id, ratio)| {
            let leg = snapshots
                .iter()
                .find(|leg| leg.symbol == id.symbol.as_str())
                .with_context(|| format!("Alpaca combo missing leg {id}"))?;
            let side = order_side(&leg.side)?;
            ensure!(
                leg.status == "filled"
                    && leg.filled_qty == Decimal::from(ratio.unsigned_abs())
                    && (side == order.order_side()) == (ratio > 0)
                    && instrument_id(&leg.symbol)? == id,
                "Alpaca combo leg {id} did not match the requested action and quantity",
            );
            let venue_id = leg.venue_id()?;
            let px = leg
                .filled_avg_price
                .context("Alpaca combo leg missing fill price")?;
            Ok(OrderFilled::new(
                order.trader_id(),
                order.strategy_id(),
                id,
                ClientOrderId::new_checked(format!(
                    "{}-LEG-{}",
                    order.client_order_id(),
                    id.symbol,
                ))?,
                VenueOrderId::new_checked(format!("{venue_id}-LEG-1"))?,
                account_id,
                trade_id(venue_id, leg.filled_qty)?,
                side,
                order.order_type(),
                quantity(leg.filled_qty)?,
                report_price(px)?,
                Currency::USD(),
                LiquiditySide::NoLiquiditySide,
                UUID4::new(),
                if let Some(filled_at) = leg.filled_at.as_deref() {
                    timestamp(filled_at)?
                } else {
                    broker.fill_timestamp()?
                },
                ts_init,
                false,
                None,
                Some(Money::zero(Currency::USD())),
                None,
            ))
        })
        .collect()
}
