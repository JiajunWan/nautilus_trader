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

//! Converts Nautilus orders to Alpaca order requests.

use anyhow::{Context, bail, ensure};
use nautilus_common::messages::execution::ModifyOrder;
use nautilus_core::Params;
use nautilus_model::{
    enums::{
        AssetClass, ContingencyType, OrderSide, OrderStatus, OrderType, TimeInForce,
        TrailingOffsetType, TriggerType,
    },
    events::OrderDeniedReason,
    identifiers::{OrderListId, VenueOrderId},
    orders::{Order, OrderAny},
    types::Price,
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

use super::advanced::AdvancedInstructions;
use crate::{
    common::ALPACA_EXTENDED_HOURS_TAG,
    option_provider::{index_underlying, is_option_symbol},
    option_spread,
};

// Locally emulated orders can keep a list ID when submitted individually
pub(super) fn is_standalone(order: &OrderAny) -> bool {
    !order.is_contingency() && !order.is_child_order()
}

pub(super) fn order_request(order: &OrderAny, params: Option<&Params>) -> anyhow::Result<Value> {
    reject_leg_intents(params)?;
    ensure!(
        is_standalone(order),
        "Submit Alpaca contingent orders as an order list",
    );
    let extended = extended_hours(order, params)?;
    let mut request = equity_request(order, extended)?;
    if let Some(instructions) = AdvancedInstructions::from_params(params)? {
        instructions.validate_order(order.order_type(), order.time_in_force(), extended)?;
        request["order_class"] = json!("simple");
        request["advanced_instructions"] = serde_json::to_value(instructions)?;
    }
    Ok(request)
}

pub(super) fn option_order_request(
    order: &OrderAny,
    params: Option<&Params>,
    underlying_class: AssetClass,
) -> anyhow::Result<Value> {
    reject_leg_intents(params)?;
    ensure!(
        is_standalone(order),
        "Submit Alpaca single-leg options as standalone orders",
    );
    ensure!(
        !order.is_quote_quantity()
            && order.quantity().as_decimal().fract().is_zero()
            && !order.quantity().is_zero(),
        "Alpaca options require a positive whole-contract base quantity",
    );
    ensure!(
        !order.is_post_only() && order.display_qty().is_none(),
        "Alpaca options do not support post-only or display quantities",
    );
    ensure!(
        AdvancedInstructions::from_params(params)?.is_none(),
        "Alpaca advanced instructions require an equity order",
    );
    let extended = extended_hours(order, params)?;
    match underlying_class {
        AssetClass::Equity => {}
        AssetClass::Index => ensure!(!extended, "Alpaca index options require regular hours"),
        _ => bail!(
            "Unsupported Alpaca option asset class for {}",
            order.instrument_id()
        ),
    }
    let order_type = order.order_type();
    ensure!(
        matches!(
            order_type,
            OrderType::Market | OrderType::Limit | OrderType::StopMarket | OrderType::StopLimit
        ),
        OrderDeniedReason::UnsupportedOrderType { order_type },
    );
    let time_in_force = order.time_in_force();
    ensure!(
        matches!(time_in_force, TimeInForce::Day | TimeInForce::Gtc),
        "Alpaca options require DAY or GTC time in force",
    );
    ensure!(
        !extended || (order_type == OrderType::Limit && time_in_force == TimeInForce::Day),
        "Alpaca options extended hours requires a DAY limit order",
    );
    ensure!(
        matches!(order.trigger_type(), None | Some(TriggerType::Default)),
        "Alpaca option stops use the venue's default trigger",
    );

    let side = order.order_side();
    let reduce_only = order.is_reduce_only();
    let is_limit = order_type == OrderType::Limit;
    let intent = match params.and_then(|params| params.get("position_intent")) {
        Some(value) => Some(
            value
                .as_str()
                .context("Alpaca position_intent must be a string")?,
        ),
        None => match (side, reduce_only) {
            (_, false) if is_limit => None,
            (OrderSide::Buy, false) => Some("buy_to_open"),
            (OrderSide::Buy, true) => Some("buy_to_close"),
            (OrderSide::Sell, _) => Some("sell_to_close"),
        },
    };
    match (side, reduce_only, intent) {
        (OrderSide::Buy, false, None | Some("buy_to_open"))
        | (OrderSide::Buy, true, Some("buy_to_close"))
        | (OrderSide::Sell, true, Some("sell_to_close"))
        | (OrderSide::Sell, false, None | Some("sell_to_open")) => {}
        // Preserve the existing closing-sell behavior for market and stop orders
        (OrderSide::Sell, false, Some("sell_to_close")) if !is_limit => {}
        _ => bail!(
            "Alpaca position_intent {} conflicts with the option order side or reduce-only flag",
            intent.unwrap_or("omitted")
        ),
    }
    let mut request = single_order_request(order, extended)?;
    if let Some(intent) = intent {
        request["position_intent"] = json!(intent);
    }
    Ok(request)
}

pub(super) fn replacement_request(
    order: &OrderAny,
    cmd: &ModifyOrder,
    venue_id: VenueOrderId,
    existing: Option<&Value>,
) -> anyhow::Result<Value> {
    use OrderType::{Limit, Market, StopLimit, StopMarket, TrailingStopMarket};

    let kind = order.order_type();
    let (has_limit, has_stop) = match kind {
        Market | TrailingStopMarket => (false, false),
        Limit => (true, false),
        StopMarket => (false, true),
        StopLimit => (true, true),
        _ => bail!(OrderDeniedReason::UnsupportedOrderType { order_type: kind }),
    };
    ensure!(
        !order.is_quote_quantity(),
        "Alpaca notional orders cannot be replaced"
    );
    let params = cmd.params.as_ref();
    if let Some(params) = params {
        for field in [
            "extended_hours",
            "time_in_force",
            "position_intent",
            "leg_position_intents",
            "trail",
            "trail_price",
            "trail_percent",
        ] {
            ensure!(
                !params.contains_key(field),
                "Alpaca modify_order cannot change {field}"
            );
        }
    }
    let spread = option_spread::is_spread(order.instrument_id());
    let mut body = Map::new();
    if let Some(qty) = cmd.quantity {
        let total = qty.as_decimal();
        ensure!(
            total.fract().is_zero()
                && order.quantity().as_decimal().fract().is_zero()
                && qty > order.filled_qty(),
            "Alpaca replacement requires whole shares or contracts and a total quantity above filled quantity",
        );
        ensure!(
            !spread || total == Decimal::ONE,
            "Alpaca combo execution supports one lot"
        );
        body.insert("qty".into(), json!(total.normalize().to_string()));
    }
    let instructions = replacement_instructions(order, existing, params)?;
    ensure!(
        cmd.quantity.is_some()
            || cmd.price.is_some()
            || cmd.trigger_price.is_some()
            || instructions.is_some(),
        "Alpaca order modify requires at least one changed field"
    );
    let has_stop = has_stop && order.is_triggered() != Some(true) && order.filled_qty().is_zero();
    ensure!(
        has_limit || cmd.price.is_none(),
        "Alpaca {kind} has no limit price"
    );
    ensure!(
        has_stop || cmd.trigger_price.is_none(),
        "Alpaca {kind} has no editable stop price"
    );
    // The SDK requires the original price fields even when changing only quantity.
    // Never copy those fields from the predecessor onto an already replaced order.
    if (has_limit && cmd.price.is_none()) || (has_stop && cmd.trigger_price.is_none()) {
        ensure!(
            order.venue_order_id() == Some(venue_id),
            "Alpaca cached prices do not belong to the active broker order"
        );
    }
    if has_limit {
        body.insert("limit_price".into(), json!(limit_price(order, cmd.price)?));
    }
    if has_stop {
        body.insert(
            "stop_price".into(),
            json!(stop_price(order, cmd.trigger_price)?),
        );
    }
    if let Some(instructions) = instructions {
        body.insert("advanced_instructions".into(), instructions);
    }
    Ok(Value::Object(body))
}

fn replacement_instructions(
    order: &OrderAny,
    existing: Option<&Value>,
    params: Option<&Params>,
) -> anyhow::Result<Option<Value>> {
    let algorithm = existing
        .and_then(|value| value.get("algorithm"))
        .and_then(Value::as_str);
    ensure!(
        algorithm != Some("DMA"),
        "Alpaca DMA orders do not support replacement",
    );

    let Some(instructions) = AdvancedInstructions::from_params(params)? else {
        return Ok(None);
    };
    ensure!(
        matches!(algorithm, Some("VWAP" | "TWAP")) && algorithm == Some(instructions.algorithm()),
        "Alpaca replacement instructions require a known original order with the same VWAP or TWAP algorithm",
    );
    instructions.validate_order(order.order_type(), order.time_in_force(), false)?;
    Ok(Some(serde_json::to_value(instructions)?))
}

/// The immutable relationships identifying a native Alpaca group, including after fills or amendments.
#[derive(Clone, Copy, Debug)]
pub(super) struct OrderGroup<'a> {
    pub root: &'a OrderAny,
    pub list: OrderListId,
    pub class: &'static str,
}

impl<'a> OrderGroup<'a> {
    pub(super) fn from_orders(
        orders: impl ExactSizeIterator<Item = &'a OrderAny> + Clone,
    ) -> anyhow::Result<Self> {
        let entry = orders.clone().find(|order| {
            order.contingency_type() == Some(ContingencyType::Oto)
                && order.parent_order_id().is_none()
        });
        let class = match (entry, orders.len()) {
            (Some(_), 2) => "oto",
            (Some(_), 3) => "bracket",
            (None, 2) => "oco",
            _ => bail!(
                "Alpaca native groups require an OTO entry with one or two exits, or two OCO exits"
            ),
        };
        let root = entry
            .or_else(|| {
                orders
                    .clone()
                    .find(|order| order.order_type() == OrderType::Limit)
            })
            .context("Alpaca OCO requires a limit take-profit order")?;
        let list = root
            .order_list_id()
            .context("Missing Alpaca order list ID")?;
        let links = root
            .linked_order_ids()
            .context("Missing Alpaca group links")?;
        let root_id = root.client_order_id();
        ensure!(
            root.parent_order_id().is_none() && links.len() == orders.len() - 1,
            "Alpaca root must link to every other order in the group",
        );
        let parent_id = entry.map(Order::client_order_id);
        for order in orders.filter(|order| order.client_order_id() != root_id) {
            ensure!(
                order.order_list_id() == Some(list)
                    && order.instrument_id() == root.instrument_id()
                    && order.strategy_id() == root.strategy_id()
                    && links.contains(&order.client_order_id())
                    && order.parent_order_id() == parent_id
                    && (order.order_side() != root.order_side()) == entry.is_some(),
                "Alpaca grouped exits must link to the root and have compatible sides",
            );
            if entry.is_none() {
                ensure!(
                    matches!(
                        root.contingency_type(),
                        Some(ContingencyType::Oco | ContingencyType::Ouo)
                    ) && order.contingency_type() == root.contingency_type()
                        && order.linked_order_ids() == Some([root_id].as_slice()),
                    "Alpaca OCO requires mutually linked OCO or OUO exits",
                );
            }
        }
        Ok(Self { root, list, class })
    }
}

pub(super) fn order_list_request<'a>(
    orders: &'a [OrderAny],
    params: Option<&Params>,
) -> anyhow::Result<(Value, OrderGroup<'a>)> {
    reject_leg_intents(params)?;
    let group = OrderGroup::from_orders(orders.iter())?;
    let root = group.root;
    let has_entry = group.class != "oco";
    ensure!(
        extended_hours_param(params)? != Some(true) && !orders.iter().any(has_extended_hours_tag),
        "Alpaca order groups do not support extended hours",
    );
    ensure!(
        AdvancedInstructions::from_params(params)?.is_none(),
        "Alpaca advanced instructions require a simple equity order",
    );
    ensure!(
        matches!(root.order_type(), OrderType::Market | OrderType::Limit),
        OrderDeniedReason::UnsupportedOrderType {
            order_type: root.order_type()
        },
    );
    ensure!(
        matches!(root.time_in_force(), TimeInForce::Day | TimeInForce::Gtc),
        "Alpaca order groups require DAY or GTC time in force",
    );
    let mut request = equity_request(root, false)?;
    request["order_class"] = json!(group.class);
    if !has_entry {
        request
            .as_object_mut()
            .expect("Equity requests are JSON objects")
            .remove("limit_price");
    }
    for order in orders {
        ensure!(
            order.quantity() == root.quantity() && order.time_in_force() == root.time_in_force(),
            "Alpaca grouped orders must share a quantity and time in force",
        );
        if has_entry && order.client_order_id() == root.client_order_id() {
            continue;
        }
        validate_equity_order(order)?;
        match order.order_type() {
            OrderType::Limit if request.get("take_profit").is_none() => {
                request["take_profit"] = json!({ "limit_price": limit_price(order, None)? });
            }
            OrderType::StopMarket | OrderType::StopLimit if request.get("stop_loss").is_none() => {
                let mut stop = json!({ "stop_price": stop_price(order, None)? });
                if order.order_type() == OrderType::StopLimit {
                    stop["limit_price"] = json!(limit_price(order, None)?);
                }
                request["stop_loss"] = stop;
            }
            OrderType::Limit | OrderType::StopMarket | OrderType::StopLimit => {
                bail!("Alpaca order group contains a duplicate take-profit or stop-loss exit")
            }
            order_type => bail!(OrderDeniedReason::UnsupportedOrderType { order_type }),
        }
    }
    Ok((request, group))
}

fn reject_leg_intents(params: Option<&Params>) -> anyhow::Result<()> {
    ensure!(
        !params.is_some_and(|p| p.contains_key("leg_position_intents")),
        "Alpaca leg_position_intents require a multi-leg option order"
    );
    Ok(())
}

pub(super) fn extended_hours(order: &OrderAny, params: Option<&Params>) -> anyhow::Result<bool> {
    let tagged = has_extended_hours_tag(order);
    let explicit = extended_hours_param(params)?;
    ensure!(
        !tagged || explicit != Some(false),
        "Alpaca extended_hours=false conflicts with the {ALPACA_EXTENDED_HOURS_TAG} order tag",
    );
    Ok(explicit.unwrap_or(tagged))
}

fn has_extended_hours_tag(order: &OrderAny) -> bool {
    order.tags().is_some_and(|tags| {
        tags.iter()
            .any(|tag| tag.as_str() == ALPACA_EXTENDED_HOURS_TAG)
    })
}

fn extended_hours_param(params: Option<&Params>) -> anyhow::Result<Option<bool>> {
    params
        .and_then(|params| params.get("extended_hours"))
        .map(|value| {
            value
                .as_bool()
                .context("Alpaca extended_hours must be a boolean")
        })
        .transpose()
}

fn validate_equity_order(order: &OrderAny) -> anyhow::Result<()> {
    ensure!(
        !is_option_symbol(order.instrument_id().symbol.as_str())
            && !option_spread::is_spread(order.instrument_id()),
        "Alpaca equity execution requires a stock symbol",
    );
    ensure!(
        !order.is_quote_quantity(),
        "Alpaca equity orders require a whole-share base quantity",
    );
    let quantity = order.quantity().as_decimal();
    ensure!(
        quantity > Decimal::ZERO && quantity.fract().is_zero(),
        "Alpaca equity orders require a positive whole-share quantity",
    );
    ensure!(
        !order.is_reduce_only(),
        "Alpaca does not support a reduce-only equity order",
    );
    ensure!(
        !order.is_post_only(),
        "Alpaca does not support post-only equity orders",
    );
    ensure!(
        order.display_qty().is_none(),
        "Alpaca does not support equity display quantities",
    );
    ensure!(
        matches!(
            order.trigger_type(),
            None | Some(TriggerType::Default | TriggerType::LastPrice)
        ),
        "Alpaca equity stops use the venue's consolidated trade trigger",
    );
    Ok(())
}

fn equity_request(order: &OrderAny, extended: bool) -> anyhow::Result<Value> {
    validate_equity_order(order)?;
    let order_type = order.order_type();
    let time_in_force = order.time_in_force();

    if extended {
        ensure!(
            order_type == OrderType::Limit
                && matches!(time_in_force, TimeInForce::Day | TimeInForce::Gtc),
            "Alpaca extended hours requires a limit order with DAY or GTC time in force",
        );
    }
    if matches!(
        order_type,
        OrderType::StopMarket | OrderType::StopLimit | OrderType::TrailingStopMarket
    ) {
        ensure!(
            matches!(time_in_force, TimeInForce::Day | TimeInForce::Gtc),
            "Alpaca supports only DAY and GTC for {order_type} orders, was {time_in_force}",
        );
    }
    single_order_request(order, extended)
}

fn single_order_request(order: &OrderAny, extended: bool) -> anyhow::Result<Value> {
    let order_type = order.order_type();
    let wire_order_type = match order_type {
        OrderType::Market => "market",
        OrderType::Limit => "limit",
        OrderType::StopMarket => "stop",
        OrderType::StopLimit => "stop_limit",
        OrderType::TrailingStopMarket => "trailing_stop",
        _ => bail!(OrderDeniedReason::UnsupportedOrderType { order_type }),
    };
    let wire_time_in_force = match order.time_in_force() {
        TimeInForce::Day => "day",
        TimeInForce::Gtc => "gtc",
        TimeInForce::Ioc => "ioc",
        TimeInForce::Fok => "fok",
        TimeInForce::AtTheOpen => "opg",
        TimeInForce::AtTheClose => "cls",
        other => bail!("Alpaca does not support time in force {other}"),
    };
    let side = match order.order_side() {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    };

    let mut request = json!({
        "symbol": order.instrument_id().symbol.to_string(),
        "qty": order.quantity().as_decimal().normalize().to_string(),
        "side": side,
        "type": wire_order_type,
        "time_in_force": wire_time_in_force,
        "client_order_id": order.client_order_id().to_string(),
        "extended_hours": extended,
    });
    match order_type {
        OrderType::Market => {}
        OrderType::Limit => request["limit_price"] = json!(limit_price(order, None)?),
        OrderType::StopMarket => request["stop_price"] = json!(stop_price(order, None)?),
        OrderType::StopLimit => {
            request["limit_price"] = json!(limit_price(order, None)?);
            request["stop_price"] = json!(stop_price(order, None)?);
        }
        OrderType::TrailingStopMarket => {
            ensure!(
                order.activation_price().is_none() && order.trigger_price().is_none(),
                "Alpaca trailing stops do not accept an activation or initial stop price",
            );
            let offset = order
                .trailing_offset()
                .context("Missing Alpaca trailing offset")?;
            ensure!(
                offset > Decimal::ZERO,
                "Alpaca trailing offset must be positive",
            );
            match order.trailing_offset_type() {
                Some(TrailingOffsetType::Price) => {
                    request["trail_price"] = json!(offset.to_string());
                }
                Some(TrailingOffsetType::BasisPoints) => {
                    let percent = (offset / Decimal::from(100)).normalize();
                    request["trail_percent"] = json!(percent.to_string());
                }
                other => {
                    bail!("Alpaca trailing offset must be a price or basis points, was {other:?}");
                }
            }
        }
        _ => unreachable!("Order type was validated"),
    }
    Ok(request)
}

fn limit_price(order: &OrderAny, replacement: Option<Price>) -> anyhow::Result<String> {
    let price = replacement
        .or_else(|| order.price())
        .context("Missing Alpaca limit price")?;
    if option_spread::is_spread(order.instrument_id()) {
        let net = super::combos::limit_price(price, order.order_side())?;
        return Ok(net.normalize().to_string());
    }

    let id = order.instrument_id();
    let symbol = id.symbol.as_str();
    let value = single_order_price(symbol, price, "limit")?;
    // SPX simple limit orders have a premium-dependent tick. Stop triggers and
    // complex order net prices do not represent a bid or offer on a single leg.
    if index_underlying(symbol) == Some("SPX") {
        let tick = if value < Decimal::from(3) {
            Decimal::new(5, 2)
        } else {
            Decimal::new(1, 1)
        };
        ensure!(
            (value % tick).is_zero(),
            "Alpaca {symbol} limit price {value} must be a multiple of {tick}"
        );
    }
    Ok(value.to_string())
}

fn stop_price(order: &OrderAny, replacement: Option<Price>) -> anyhow::Result<String> {
    let price = replacement
        .or_else(|| order.trigger_price())
        .context("Missing Alpaca stop price")?;
    Ok(single_order_price(order.instrument_id().symbol.as_str(), price, "stop")?.to_string())
}

fn single_order_price(symbol: &str, price: Price, field: &str) -> anyhow::Result<Decimal> {
    let value = price.as_decimal().normalize();
    ensure!(
        value > Decimal::ZERO,
        "Alpaca {field} price must be positive"
    );
    // Penny Program quoting tiers alone do not determine whether the broker
    // accepts an equity option order. Leave finer contract rules to Alpaca.
    let decimals = if value < Decimal::ONE && !is_option_symbol(symbol) {
        4
    } else {
        2
    };
    ensure!(
        value.scale() <= decimals,
        "Alpaca {symbol} {field} price {value} exceeds {decimals} decimal places"
    );
    Ok(value)
}

pub(super) fn parse_order_type(value: &str) -> anyhow::Result<OrderType> {
    Ok(match value {
        "market" => OrderType::Market,
        "limit" => OrderType::Limit,
        "stop" => OrderType::StopMarket,
        "stop_limit" => OrderType::StopLimit,
        "trailing_stop" => OrderType::TrailingStopMarket,
        _ => bail!("Unknown Alpaca order type {value}"),
    })
}

pub(super) fn parse_time_in_force(value: &str) -> anyhow::Result<TimeInForce> {
    Ok(match value {
        "day" => TimeInForce::Day,
        "gtc" => TimeInForce::Gtc,
        "ioc" => TimeInForce::Ioc,
        "fok" => TimeInForce::Fok,
        "opg" => TimeInForce::AtTheOpen,
        "cls" => TimeInForce::AtTheClose,
        _ => bail!("Unknown Alpaca time in force {value}"),
    })
}

pub(super) fn parse_order_status(value: &str) -> anyhow::Result<OrderStatus> {
    Ok(match value {
        "pending_new" | "held" => OrderStatus::Submitted,
        "new" | "accepted" | "accepted_for_bidding" | "stopped" | "suspended" | "done_for_day" => {
            OrderStatus::Accepted
        }
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "replaced" => OrderStatus::Canceled,
        "expired" => OrderStatus::Expired,
        "rejected" => OrderStatus::Rejected,
        "pending_cancel" => OrderStatus::PendingCancel,
        "pending_replace" => OrderStatus::PendingUpdate,
        _ => bail!("Unknown Alpaca order status {value}"),
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::{ClientOrderId, InstrumentId, OrderListId, new_generic_spread_id},
        orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn order_builder(order_type: OrderType, client_order_id: &str) -> OrderTestBuilder {
        let mut builder = OrderTestBuilder::new(order_type);
        builder
            .instrument_id(InstrumentId::from("SPY.ALPACA"))
            .client_order_id(ClientOrderId::new(client_order_id))
            .quantity(Quantity::from(1))
            .time_in_force(TimeInForce::Day);
        builder
    }

    fn amend(
        order: &OrderAny,
        qty: Option<Quantity>,
        limit: Option<Price>,
        stop: Option<Price>,
    ) -> ModifyOrder {
        ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            qty,
            limit,
            stop,
            nautilus_core::UUID4::new(),
            0.into(),
            None,
            None,
        )
    }

    #[rstest]
    #[case("SPY", "0.9999", "0.0001", true)]
    #[case("SPY", "0.99999", "0.9000", false)]
    #[case("SPY", "1.0000", "1.0100", true)]
    #[case("SPY", "1.001", "1", false)]
    #[case("SPY", "702.9325", "702.93", false)]
    #[case("SPY", "702.93", "702.9325", false)]
    #[case("SPY", "0", "1", false)]
    #[case("SPY", "1", "0", false)]
    #[case("SPY261214C00710000", "3.01", "2.99", true)]
    #[case("NU261204P00015000", "3.02", "3.00", true)]
    #[case("NVDA261218C00130000", "0.125", "0.12", false)]
    #[case("NVDA261218C00130000", "0.12", "0.125", false)]
    #[case("SPXW261211P07000000", "2.95", "2.90", true)]
    #[case("SPXW261211P07000000", "2.99", "2.90", false)]
    #[case("SPX261218C00200000", "3.00", "2.95", true)]
    #[case("SPXO261216C01600000", "3.05", "3.00", false)]
    #[case("SPXW261211P07000000", "3.10", "3.00", true)]
    fn checks_limit_and_stop_prices_on_submit_and_replace(
        #[case] symbol: &str,
        #[case] limit: &str,
        #[case] stop: &str,
        #[case] valid: bool,
    ) {
        let id = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
        let order = order_builder(OrderType::StopLimit, "PRICES")
            .instrument_id(id)
            .price(Price::from(limit))
            .trigger_price(Price::from(stop))
            .build();
        let result = if is_option_symbol(symbol) {
            let class = if index_underlying(symbol).is_some() {
                AssetClass::Index
            } else {
                AssetClass::Equity
            };
            option_order_request(&order, None, class)
        } else {
            order_request(&order, None)
        };
        let original = order_builder(OrderType::StopLimit, "PRICES")
            .instrument_id(id)
            .price(Price::from("2.00"))
            .trigger_price(Price::from("1.00"))
            .build();
        let cmd = amend(&original, None, order.price(), order.trigger_price());
        let replacement = replacement_request(&original, &cmd, "venue".into(), None);
        assert_eq!(result.is_ok(), valid, "{result:?}");
        assert_eq!(replacement.is_ok(), valid, "{replacement:?}");
        if valid {
            let (body, patch) = (result.unwrap(), replacement.unwrap());
            for (field, value) in [("limit_price", limit), ("stop_price", stop)] {
                let expected = Decimal::from_str_exact(value)
                    .unwrap()
                    .normalize()
                    .to_string();
                assert_eq!(body[field], expected);
                assert_eq!(patch[field], expected);
            }
        }
    }

    #[rstest]
    #[case(OrderSide::Buy, 1, "0.15")]
    #[case(OrderSide::Sell, -1, "-0.15")]
    fn maps_roll_intents_by_contract_in_both_spread_orientations(
        #[case] side: OrderSide,
        #[case] direction: i64,
        #[case] limit: &str,
    ) {
        let roll = [
            ("SPY261218C00700000", 1, "buy_to_open"),
            ("SPY261211C00705000", 1, "buy_to_close"),
            ("SPY261218C00705000", -1, "sell_to_open"),
            ("SPY261211C00700000", -1, "sell_to_close"),
        ];
        let spread = new_generic_spread_id(&roll.map(|(symbol, ratio, _)| {
            (
                crate::provider::instrument_id(symbol).unwrap(),
                direction * ratio,
            )
        }))
        .unwrap();
        let order = order_builder(OrderType::Limit, "ROLL")
            .instrument_id(spread)
            .side(side)
            .price(Price::from("0.15"))
            .build();
        let intents = Map::from_iter(roll.map(|(s, _, intent)| (s.to_string(), json!(intent))));
        let params = Params::new([("leg_position_intents".to_owned(), json!(intents))].into());
        let legs = option_spread::legs(spread).unwrap();
        let body = super::super::combos::request(&order, &legs, Some(&params), false).unwrap();
        assert_eq!(body["limit_price"], limit);
        assert_eq!(body["legs"].as_array().unwrap().len(), 4);
        for leg in body["legs"].as_array().unwrap() {
            let symbol = leg["symbol"].as_str().unwrap();
            assert_eq!(leg["position_intent"], intents[symbol]);
            assert_eq!(leg["ratio_qty"], "1");
            assert_eq!(
                leg["side"],
                if intents[symbol].as_str().unwrap().starts_with("buy") {
                    "buy"
                } else {
                    "sell"
                }
            );
        }
    }

    #[rstest]
    #[case::not_a_map(false, json!(["buy_to_close", "sell_to_open"]))]
    #[case::missing(false, json!({"SPY261211C00700000": "buy_to_close"}))]
    #[case::unknown(false, json!({"SPY261211C00700000":"buy_to_close", "OTHER":"sell_to_open"}))]
    #[case::null(false, json!({"SPY261211C00700000":null, "SPY261218C00700000":"sell_to_open"}))]
    #[case::side(false, json!({"SPY261211C00700000":"sell_to_close", "SPY261218C00700000":"sell_to_open"}))]
    #[case::all_close(false, json!({"SPY261211C00700000":"buy_to_close", "SPY261218C00700000":"sell_to_close"}))]
    #[case::reduce_only(true, json!({"SPY261211C00700000":"buy_to_close", "SPY261218C00700000":"sell_to_open"}))]
    fn denies_ambiguous_combo_intents(#[case] reduce_only: bool, #[case] intents: Value) {
        let legs = [
            (InstrumentId::from("SPY261211C00700000.ALPACA"), 1),
            (InstrumentId::from("SPY261218C00700000.ALPACA"), -1),
        ];
        let order = order_builder(OrderType::Limit, "ROLL")
            .instrument_id(new_generic_spread_id(&legs).unwrap())
            .side(OrderSide::Buy)
            .price(Price::from("0.15"))
            .reduce_only(reduce_only)
            .build();
        let params = Params::new([("leg_position_intents".to_owned(), intents)].into());
        assert!(super::super::combos::request(&order, &legs, Some(&params), false).is_err());
    }

    #[rstest]
    fn leg_intents_are_exclusive_to_combo_submission() {
        let params = Params::new(
            [(
                "leg_position_intents".to_owned(),
                json!({
                    "SPY261211C00700000":"buy_to_close", "SPY261218C00700000":"sell_to_open"
                }),
            )]
            .into(),
        );
        let stock = order_builder(OrderType::Limit, "STOCK")
            .price(Price::from("0.15"))
            .build();
        let old = InstrumentId::from("SPY261211C00700000.ALPACA");
        let option = order_builder(OrderType::Limit, "SINGLE")
            .instrument_id(old)
            .price(Price::from("0.15"))
            .build();
        assert!(order_request(&stock, Some(&params)).is_err());
        assert!(option_order_request(&option, Some(&params), AssetClass::Equity).is_err());
        let legs = [
            (old, 1),
            (InstrumentId::from("SPY261218C00700000.ALPACA"), -1),
        ];
        let order = order_builder(OrderType::Limit, "ROLL")
            .instrument_id(new_generic_spread_id(&legs).unwrap())
            .price(Price::from("0.15"))
            .build();
        let mut cmd = amend(&order, None, Some(Price::from("0.20")), None);
        cmd.params = Some(params);
        assert!(
            replacement_request(&order, &cmd, "parent".into(), None)
                .unwrap_err()
                .to_string()
                .contains("leg_position_intents")
        );
        let single = Params::new([("position_intent".to_owned(), json!("buy_to_open"))].into());
        assert!(super::super::combos::request(&order, &legs, Some(&single), false).is_err());
    }

    #[rstest]
    fn combo_limits_keep_their_sign_and_ignore_single_leg_premium_bands() {
        let net = super::super::combos::limit_price;
        assert_eq!(
            net(Price::from("3.05"), OrderSide::Buy).unwrap(),
            Decimal::new(305, 2)
        );
        assert_eq!(
            net(Price::from("3.05"), OrderSide::Sell).unwrap(),
            Decimal::new(-305, 2)
        );
        assert!(net(Price::from("3.005"), OrderSide::Sell).is_err());
    }

    #[rstest]
    #[case::market(OrderType::Market, TimeInForce::Day, false, false, true)]
    #[case::moo(OrderType::Market, TimeInForce::AtTheOpen, false, false, true)]
    #[case::moc(OrderType::Market, TimeInForce::AtTheClose, false, false, true)]
    #[case::market_price(OrderType::Market, TimeInForce::Day, true, false, false)]
    #[case::loo(OrderType::Limit, TimeInForce::AtTheOpen, true, false, true)]
    #[case::loc(OrderType::Limit, TimeInForce::AtTheClose, true, false, true)]
    #[case::limit_trigger(OrderType::Limit, TimeInForce::Gtc, false, true, false)]
    #[case::limit_qty_only(OrderType::Limit, TimeInForce::Gtc, false, false, true)]
    #[case::stop_qty_only(OrderType::StopMarket, TimeInForce::Day, false, false, true)]
    #[case::stop_limit_price_only(OrderType::StopLimit, TimeInForce::Day, true, false, true)]
    #[case::stop(OrderType::StopMarket, TimeInForce::Gtc, false, true, true)]
    #[case::stop_limit(OrderType::StopLimit, TimeInForce::Day, true, true, true)]
    #[case::stop_limit_trigger_only(OrderType::StopLimit, TimeInForce::Day, false, true, true)]
    #[case::trailing_quantity(OrderType::TrailingStopMarket, TimeInForce::Day, false, false, true)]
    #[case::trailing_absolute_stop(
        OrderType::TrailingStopMarket,
        TimeInForce::Day,
        false,
        true,
        false
    )]
    fn encodes_native_modify_fields(
        #[case] kind: OrderType,
        #[case] tif: TimeInForce,
        #[case] limit: bool,
        #[case] stop: bool,
        #[case] eligible: bool,
    ) {
        let mut order = order_builder(kind, "original")
            .time_in_force(tif)
            .price(Price::from("20"))
            .trigger_price(Price::from("19"))
            .trailing_offset(Decimal::ONE)
            .trailing_offset_type(TrailingOffsetType::Price)
            .build();
        let venue = VenueOrderId::from("venue");
        order
            .apply(TestOrderEventStubs::accepted(
                &order,
                "ALPACA-001".into(),
                venue,
            ))
            .unwrap();
        let cmd = amend(
            &order,
            Some(Quantity::from(3)),
            limit.then(|| Price::from("21.00")),
            stop.then(|| Price::from("20.00")),
        );
        let request = replacement_request(&order, &cmd, "venue".into(), None);
        if eligible {
            let mut expected = json!({"qty":"3"});
            if matches!(kind, OrderType::Limit | OrderType::StopLimit) {
                expected["limit_price"] = json!(if limit { "21" } else { "20" });
            }
            if matches!(kind, OrderType::StopMarket | OrderType::StopLimit) {
                expected["stop_price"] = json!(if stop { "20" } else { "19" });
            }
            assert_eq!(request.unwrap(), expected);
        } else {
            assert!(request.is_err());
        }
    }

    #[test]
    fn partial_stop_fill_preserves_limit_and_requires_total_above_filled() {
        let mut order = order_builder(OrderType::StopLimit, "original")
            .instrument_id(InstrumentId::from("AAPL.ALPACA"))
            .quantity(Quantity::from(5))
            .price(Price::from("20"))
            .trigger_price(Price::from("19"))
            .build();
        let venue = VenueOrderId::from("venue");
        let account = nautilus_model::identifiers::AccountId::from("ALPACA-001");
        order
            .apply(TestOrderEventStubs::accepted(&order, account, venue))
            .unwrap();
        let instrument = nautilus_model::instruments::stubs::equity_aapl().into();
        order
            .apply(TestOrderEventStubs::filled(
                &order,
                &instrument,
                None,
                None,
                Some(Price::from("20")),
                Some(Quantity::from(2)),
                None,
                None,
                None,
                Some(account),
            ))
            .unwrap();
        let mut cmd = amend(&order, Some(Quantity::from(3)), None, None);
        assert_eq!(
            replacement_request(&order, &cmd, venue, None).unwrap(),
            json!({"qty":"3","limit_price":"20"})
        );
        assert!(replacement_request(&order, &cmd, "successor".into(), None).is_err());
        cmd.trigger_price = Some(Price::from("19.50"));
        assert!(replacement_request(&order, &cmd, venue, None).is_err());
        cmd.trigger_price = None;
        for total in ["0", "1", "2", "2.5"] {
            cmd.quantity = Some(Quantity::from(total));
            assert!(replacement_request(&order, &cmd, venue, None).is_err());
        }
    }

    #[rstest]
    #[case(TimeInForce::Day, "day", true)]
    #[case(TimeInForce::Gtc, "gtc", true)]
    #[case(TimeInForce::AtTheOpen, "opg", false)]
    #[case(TimeInForce::AtTheClose, "cls", false)]
    #[case(TimeInForce::Ioc, "ioc", false)]
    #[case(TimeInForce::Fok, "fok", false)]
    fn maps_limit_sessions(
        #[case] time_in_force: TimeInForce,
        #[case] wire_tif: &str,
        #[case] is_extended: bool,
    ) {
        let order = order_builder(OrderType::Limit, "ORDER-1")
            .price(Price::from("420.1200"))
            .time_in_force(time_in_force)
            .build();
        let params = Params::new([("extended_hours".to_string(), json!(is_extended))].into());
        let body = order_request(&order, Some(&params)).unwrap();
        assert_eq!(body["symbol"], "SPY");
        assert_eq!(body["qty"], "1");
        assert_eq!(body["type"], "limit");
        assert_eq!(body["limit_price"], "420.12");
        assert_eq!(body["time_in_force"], wire_tif);
        assert_eq!(body["extended_hours"], is_extended);
        assert_eq!(parse_time_in_force(wire_tif).unwrap(), time_in_force);
    }

    #[rstest]
    fn uses_canonical_denial_for_unsupported_order_types() {
        let order_type = OrderType::MarketToLimit;
        let equity = order_builder(order_type, "EQUITY-1").build();
        let option = order_builder(order_type, "OPTION-1")
            .instrument_id(InstrumentId::from("SPY261120C00745000.ALPACA"))
            .build();
        let spread = new_generic_spread_id(&[
            (option.instrument_id(), 1),
            (InstrumentId::from("SPY261120C00750000.ALPACA"), -1),
        ])
        .unwrap();
        let combo = order_builder(order_type, "COMBO-1")
            .instrument_id(spread)
            .build();
        for result in [
            order_request(&equity, None),
            option_order_request(&option, None, AssetClass::Equity),
            super::super::combos::request(
                &combo,
                &option_spread::legs(spread).unwrap(),
                None,
                false,
            ),
        ] {
            assert_eq!(
                result.unwrap_err().downcast_ref::<OrderDeniedReason>(),
                Some(&OrderDeniedReason::UnsupportedOrderType { order_type })
            );
        }
    }

    #[rstest]
    fn denies_extended_market_order() {
        let order = order_builder(OrderType::Market, "ORDER-1").build();
        let params = Params::new([("extended_hours".to_string(), json!(true))].into());
        assert!(order_request(&order, Some(&params)).is_err());
    }

    #[rstest]
    #[case(None, true)]
    #[case(Some(true), true)]
    #[case(Some(false), false)]
    fn validates_extended_hours_tag_and_parameter(
        #[case] explicit: Option<bool>,
        #[case] valid: bool,
    ) {
        let order = order_builder(OrderType::Limit, "ORDER-1")
            .price(Price::from("420.12"))
            .tags(vec![ALPACA_EXTENDED_HOURS_TAG.into()])
            .build();
        let params =
            explicit.map(|value| Params::new([("extended_hours".into(), json!(value))].into()));
        let result = order_request(&order, params.as_ref());
        if valid {
            assert_eq!(result.unwrap()["extended_hours"], true);
        } else {
            assert!(result.is_err());
        }
    }

    #[rstest]
    #[case("SPY261118C00717000.ALPACA")]
    #[case("SPX261120C04000000.ALPACA")]
    #[case("SPXW261118C06450000.ALPACA")]
    fn denies_options_in_the_equity_order_path(#[case] id: &str) {
        let order = order_builder(OrderType::Market, "ORDER-1")
            .instrument_id(InstrumentId::from(id))
            .build();
        let error = order_request(&order, None).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Alpaca equity execution requires a stock symbol"
        );
    }

    #[rstest]
    #[case(
        OrderType::Market,
        OrderSide::Buy,
        false,
        false,
        None,
        "market",
        "buy_to_open"
    )]
    #[case(
        OrderType::Market,
        OrderSide::Sell,
        false,
        false,
        None,
        "market",
        "sell_to_close"
    )]
    #[case(
        OrderType::Limit,
        OrderSide::Sell,
        true,
        false,
        None,
        "limit",
        "sell_to_close"
    )]
    #[case(
        OrderType::Limit,
        OrderSide::Sell,
        false,
        true,
        Some("sell_to_open"),
        "limit",
        "sell_to_open"
    )]
    #[case(
        OrderType::Limit,
        OrderSide::Buy,
        true,
        true,
        None,
        "limit",
        "buy_to_close"
    )]
    fn maps_option_position_intent(
        #[case] order_type: OrderType,
        #[case] side: OrderSide,
        #[case] reduce_only: bool,
        #[case] extended: bool,
        #[case] explicit_intent: Option<&str>,
        #[case] wire_type: &str,
        #[case] wire_intent: &str,
    ) {
        let order = order_builder(order_type, "OPT-1")
            .instrument_id(InstrumentId::from("SPY261120C00745000.ALPACA"))
            .side(side)
            .reduce_only(reduce_only)
            .price(Price::from("2.40"))
            .build();
        let mut params = [("extended_hours".to_owned(), json!(extended))].to_vec();
        if let Some(intent) = explicit_intent {
            params.push(("position_intent".to_owned(), json!(intent)));
        }
        let params = Params::new(params.into_iter().collect());
        let request = option_order_request(&order, Some(&params), AssetClass::Equity).unwrap();
        assert_eq!(request["symbol"], "SPY261120C00745000");
        assert_eq!(request["qty"], "1");
        assert_eq!(request["time_in_force"], "day");
        assert_eq!(request["type"], wire_type);
        assert_eq!(request["position_intent"], wire_intent);
        assert_eq!(request["extended_hours"], extended);
        if order_type == OrderType::Limit {
            assert_eq!(request["limit_price"], "2.4");
        } else {
            assert!(request.get("limit_price").is_none());
        }
    }

    #[rstest]
    #[case::buy(OrderSide::Buy, false, None)]
    #[case::sell(OrderSide::Sell, false, None)]
    #[case::buy_to_close(OrderSide::Buy, true, Some("buy_to_close"))]
    #[case::sell_to_close(OrderSide::Sell, true, Some("sell_to_close"))]
    fn maps_option_limit_intent_the_same_in_both_sessions(
        #[case] side: OrderSide,
        #[case] reduce_only: bool,
        #[case] expected: Option<&str>,
        #[values(false, true)] extended: bool,
    ) {
        let order = order_builder(OrderType::Limit, "OPT-INFER")
            .instrument_id(InstrumentId::from("AAL261204C00013000.ALPACA"))
            .side(side)
            .reduce_only(reduce_only)
            .price(Price::from("0.25"))
            .build();
        let params = Params::new([("extended_hours".to_owned(), json!(extended))].into());
        let wire = option_order_request(&order, Some(&params), AssetClass::Equity).unwrap();
        assert_eq!(
            wire.get("position_intent"),
            expected.map(|s| json!(s)).as_ref()
        );
        assert_eq!(wire["extended_hours"], extended);
    }

    #[rstest]
    #[case(OrderSide::Sell, true, json!("sell_to_open"))]
    #[case(OrderSide::Buy, false, json!("sell_to_open"))]
    #[case(OrderSide::Buy, false, json!("buy_to_close"))]
    #[case(OrderSide::Sell, false, json!("sell_to_close"))]
    #[case(OrderSide::Buy, true, json!("buy_to_open"))]
    #[case(OrderSide::Sell, false, json!("buy_to_open"))]
    #[case(OrderSide::Sell, false, json!("open"))]
    #[case(OrderSide::Sell, false, json!(true))]
    fn denies_incompatible_option_position_intent(
        #[case] side: OrderSide,
        #[case] reduce_only: bool,
        #[case] intent: Value,
    ) {
        let order = order_builder(OrderType::Limit, "OPT-1")
            .instrument_id(InstrumentId::from("SPY261120C00745000.ALPACA"))
            .side(side)
            .reduce_only(reduce_only)
            .price(Price::from("2.40"))
            .build();
        let params = Params::new([("position_intent".to_owned(), intent)].into());
        assert!(option_order_request(&order, Some(&params), AssetClass::Equity).is_err());
    }

    #[rstest]
    #[case(OrderType::Limit, TimeInForce::Gtc, Quantity::from(1), true)]
    #[case(OrderType::Limit, TimeInForce::Day, Quantity::from("0.5"), false)]
    #[case(OrderType::Market, TimeInForce::Day, Quantity::from(1), true)]
    #[case(OrderType::StopMarket, TimeInForce::Day, Quantity::from(1), true)]
    #[case(OrderType::StopLimit, TimeInForce::Ioc, Quantity::from(1), false)]
    fn rejects_invalid_option_combinations(
        #[case] order_type: OrderType,
        #[case] time_in_force: TimeInForce,
        #[case] quantity: Quantity,
        #[case] extended: bool,
    ) {
        let order = order_builder(order_type, "OPT-1")
            .instrument_id(InstrumentId::from("SPY261120C00745000.ALPACA"))
            .price(Price::from("2.40"))
            .trigger_price(Price::from("2.30"))
            .quantity(quantity)
            .time_in_force(time_in_force)
            .build();
        let params = Params::new([("extended_hours".to_string(), json!(extended))].into());
        assert!(option_order_request(&order, Some(&params), AssetClass::Equity).is_err());
    }

    #[rstest]
    #[case(OrderType::Market, "market", None, None)]
    #[case(OrderType::Limit, "limit", Some("2.4"), None)]
    #[case(OrderType::StopMarket, "stop", None, Some("2.3"))]
    #[case(OrderType::StopLimit, "stop_limit", Some("2.4"), Some("2.3"))]
    fn maps_regular_option_orders(
        #[values(AssetClass::Equity, AssetClass::Index)] asset_class: AssetClass,
        #[values(TimeInForce::Day, TimeInForce::Gtc)] tif: TimeInForce,
        #[case] order_type: OrderType,
        #[case] wire_type: &str,
        #[case] limit: Option<&str>,
        #[case] trigger: Option<&str>,
    ) {
        let order = order_builder(order_type, "OPT-ORDERS")
            .side(OrderSide::Buy)
            .instrument_id(InstrumentId::from(match asset_class {
                AssetClass::Equity => "SPY261204C00745000.ALPACA",
                _ => "SPXW261204C06800000.ALPACA",
            }))
            .price(Price::from("2.40"))
            .trigger_price(Price::from("2.30"))
            .time_in_force(tif)
            .build();
        let request = option_order_request(&order, None, asset_class).unwrap();
        assert_eq!(request["type"], wire_type);
        assert_eq!(
            parse_time_in_force(request["time_in_force"].as_str().unwrap()).unwrap(),
            tif
        );
        assert_eq!(request.get("limit_price").and_then(Value::as_str), limit);
        assert_eq!(request.get("stop_price").and_then(Value::as_str), trigger);
        assert_eq!(
            request.get("position_intent").and_then(Value::as_str),
            (order_type != OrderType::Limit).then_some("buy_to_open"),
        );
    }

    #[test]
    fn rejects_an_explicit_option_stop_trigger_source() {
        let order = order_builder(OrderType::StopMarket, "OPT-TRIGGER")
            .instrument_id(InstrumentId::from("SPY261204C00745000.ALPACA"))
            .trigger_price(Price::from("2.30"))
            .trigger_type(TriggerType::LastPrice)
            .build();
        assert!(option_order_request(&order, None, AssetClass::Equity).is_err());
    }

    #[rstest]
    #[case::moo(TimeInForce::AtTheOpen, "opg")]
    #[case::moc(TimeInForce::AtTheClose, "cls")]
    #[case::ioc(TimeInForce::Ioc, "ioc")]
    fn maps_premium_market_tif(#[case] time_in_force: TimeInForce, #[case] expected: &str) {
        let order = order_builder(OrderType::Market, "ORDER-1")
            .time_in_force(time_in_force)
            .build();
        let body = order_request(&order, None).unwrap();
        assert_eq!(body["type"], "market");
        assert_eq!(body["time_in_force"], expected);
        assert!(body.get("advanced_instructions").is_none());
    }

    #[rstest]
    #[case::vwap(
        OrderType::Market,
        false,
        json!({"algorithm": "VWAP", "max_percentage": "0.125"})
    )]
    #[case::twap(
        OrderType::Limit,
        false,
        json!({"algorithm": "TWAP", "max_percentage": "0.25"})
    )]
    #[case::dma(
        OrderType::Limit,
        true,
        json!({"algorithm": "DMA", "destination": "ARCA", "display_qty": "100"})
    )]
    fn attaches_elite_instructions_to_simple_order(
        #[case] order_type: OrderType,
        #[case] extended: bool,
        #[case] instructions: Value,
    ) {
        let mut builder = order_builder(order_type, "ORDER-1");
        builder.quantity(Quantity::from(100));
        if order_type == OrderType::Limit {
            builder.price(Price::from("420.12"));
        }
        let params = Params::new(
            [
                ("extended_hours".to_string(), json!(extended)),
                ("advanced_instructions".to_string(), instructions.clone()),
            ]
            .into(),
        );

        let body = order_request(&builder.build(), Some(&params)).unwrap();
        assert_eq!(body["order_class"], "simple");
        assert_eq!(body["time_in_force"], "day");
        assert_eq!(body["advanced_instructions"], instructions);
    }

    #[rstest]
    fn denies_advanced_instructions_on_auction_order() {
        let order = order_builder(OrderType::Market, "ORDER-1")
            .time_in_force(TimeInForce::AtTheOpen)
            .build();
        let params =
            Params::new([("advanced_instructions".into(), json!({"algorithm": "VWAP"}))].into());
        assert!(order_request(&order, Some(&params)).is_err());
    }

    #[rstest]
    #[case::vwap("VWAP")]
    #[case::twap("TWAP")]
    fn replaces_scheduled_instructions_with_a_complete_object(#[case] algorithm: &str) {
        let order = order_builder(OrderType::Market, "ORDER-1").build();
        let original = json!({"algorithm": algorithm, "max_percentage": "0.2"});
        let replacement = json!({
            "algorithm": algorithm,
            "end_time": "2026-11-18T20:00:00Z",
            "max_percentage": "0.3",
        });
        let params =
            Params::new([("advanced_instructions".to_owned(), replacement.clone())].into());
        assert_eq!(
            replacement_instructions(&order, Some(&original), Some(&params)).unwrap(),
            Some(replacement),
        );
        assert_eq!(
            replacement_instructions(&order, Some(&original), None).unwrap(),
            None,
        );
    }

    #[rstest]
    #[case::unknown(None)]
    #[case::other_algorithm(Some(json!({"algorithm": "TWAP"})))]
    #[case::dma(Some(json!({"algorithm": "DMA", "destination": "ARCA"})))]
    fn cannot_add_or_switch_algorithm_on_replacement(#[case] existing: Option<Value>) {
        let order = order_builder(OrderType::Market, "ORDER-1").build();
        let params = Params::new(
            [(
                "advanced_instructions".to_owned(),
                json!({"algorithm": "VWAP"}),
            )]
            .into(),
        );
        assert!(replacement_instructions(&order, existing.as_ref(), Some(&params)).is_err());
    }

    #[rstest]
    fn denies_dma_price_change_even_when_advanced_instructions_are_omitted() {
        let order = order_builder(OrderType::Market, "ORDER-1").build();
        let existing = json!({"algorithm": "DMA", "destination": "NYSE"});
        let error = replacement_instructions(&order, Some(&existing), None).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("DMA orders do not support replacement")
        );
    }

    #[rstest]
    fn converts_trailing_basis_points_to_percent() {
        let order = order_builder(OrderType::TrailingStopMarket, "ORDER-1")
            .trailing_offset(Decimal::from(25))
            .trailing_offset_type(TrailingOffsetType::BasisPoints)
            .build();
        let body = order_request(&order, None).unwrap();
        assert_eq!(body["type"], "trailing_stop");
        assert_eq!(body["trail_percent"], "0.25");
        assert!(body.get("trail_price").is_none());
    }

    #[rstest]
    #[case::oto(true, "oto")]
    #[case::oco(false, "oco")]
    fn encodes_two_order_contingencies(#[case] has_entry: bool, #[case] expected: &str) {
        let list_id = OrderListId::new("GROUP-2");
        let root_id = ClientOrderId::new("ROOT");
        let stop_id = ClientOrderId::new("STOP");
        let root_contingency = if has_entry {
            ContingencyType::Oto
        } else {
            ContingencyType::Oco
        };
        let root = order_builder(OrderType::Limit, "ROOT")
            .price(Price::from("422.00"))
            .side(if has_entry {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            })
            .order_list_id(list_id)
            .linked_order_ids(vec![stop_id])
            .contingency_type(root_contingency)
            .build();
        let mut stop = order_builder(OrderType::StopMarket, "STOP");
        stop.side(OrderSide::Sell)
            .trigger_price(Price::from("420.00"))
            .order_list_id(list_id);
        if has_entry {
            stop.parent_order_id(root_id);
        } else {
            stop.contingency_type(ContingencyType::Oco)
                .linked_order_ids(vec![root_id]);
        }

        let (body, _) = order_list_request(&[root.clone(), stop.build()], None).unwrap();
        assert_eq!(body["order_class"], expected);
        assert_eq!(body["stop_loss"]["stop_price"], "420");
        assert_eq!(body.get("take_profit").is_some(), !has_entry);
        assert_eq!(body.get("limit_price").is_some(), has_entry);

        stop.trigger_price(Price::from("420.123"));
        let result = order_list_request(&[root, stop.build()], None).map(|(body, _)| body);
        assert!(result.unwrap_err().to_string().contains("stop price"));
    }

    #[rstest]
    fn encodes_bracket_as_one_request() {
        let entry_id = ClientOrderId::new("ENTRY");
        let limit_id = ClientOrderId::new("TAKE-PROFIT");
        let stop_id = ClientOrderId::new("STOP-LOSS");
        let list_id = OrderListId::new("GROUP-1");
        let entry = order_builder(OrderType::Market, "ENTRY")
            .order_list_id(list_id)
            .linked_order_ids(vec![limit_id, stop_id])
            .contingency_type(ContingencyType::Oto)
            .build();
        let take_profit = order_builder(OrderType::Limit, "TAKE-PROFIT")
            .side(OrderSide::Sell)
            .price(Price::from("422.00"))
            .order_list_id(list_id)
            .parent_order_id(entry_id)
            .linked_order_ids(vec![stop_id])
            .contingency_type(ContingencyType::Ouo)
            .build();
        let stop_loss = order_builder(OrderType::StopLimit, "STOP-LOSS")
            .side(OrderSide::Sell)
            .trigger_price(Price::from("420.00"))
            .price(Price::from("419.50"))
            .order_list_id(list_id)
            .parent_order_id(entry_id)
            .linked_order_ids(vec![limit_id])
            .contingency_type(ContingencyType::Ouo)
            .build();

        let (body, _) = order_list_request(&[entry, take_profit, stop_loss], None).unwrap();
        assert_eq!(body["client_order_id"], "ENTRY");
        assert_eq!(body["order_class"], "bracket");
        assert_eq!(body["take_profit"]["limit_price"], "422");
        assert_eq!(body["stop_loss"]["stop_price"], "420");
        assert_eq!(body["stop_loss"]["limit_price"], "419.5");
    }
}
