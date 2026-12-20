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

mod cancels;

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    sync::Arc,
};

use ahash::AHashMap;
use anyhow::{Context, ensure};
pub(super) use cancels::CancelRoute;
use nautilus_common::{cache::fifo::FifoCacheMap, messages::ExecutionReport};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{ExecutionEventEmitter, execution::failure::CommandFailure};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus},
    events::OrderEventAny,
    identifiers::{AccountId, ClientOrderId, InstrumentId, OrderListId, TradeId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money, Quantity},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Notify;

use super::{
    combos,
    orders::{OrderGroup, parse_order_status},
    reconciliation::{FillCoverage, StartupFills, StartupScope},
    reports::{BrokerOrder, order_side, quantity, report_price, timestamp, trade_id},
};
use crate::{option_spread, provider::instrument_id};

const MAX_DEFERRED_GROUP_UPDATES: usize = 256;
const MAX_DEFERRED_EXTERNAL_CLOSES: usize = 256;

#[derive(Clone, Debug, Deserialize)]
pub(super) struct TradeUpdate {
    event: String,
    pub order: BrokerOrder,
    timestamp: Option<String>,
    qty: Option<Decimal>,
    price: Option<Decimal>,
}

impl TradeUpdate {
    pub(super) fn ts_event(&self) -> anyhow::Result<UnixNanos> {
        self.timestamp
            .as_deref()
            .map_or_else(|| self.order.last_update_time(), timestamp)
    }

    pub(super) fn is_fill(&self) -> bool {
        matches!(self.event.as_str(), "fill" | "partial_fill")
    }

    fn is_cancel_or_expiry(&self) -> bool {
        matches!(self.event.as_str(), "canceled" | "expired")
    }

    pub(super) fn carries_fill_evidence(&self) -> bool {
        self.is_fill() || self.is_cancel_or_expiry()
    }

    pub(super) fn affects_account(&self) -> bool {
        matches!(
            self.event.as_str(),
            "accepted"
                | "pending_new"
                | "new"
                | "partial_fill"
                | "fill"
                | "pending_replace"
                | "replaced"
                | "order_replace_rejected"
                | "canceled"
                | "expired"
                | "rejected"
                | "done_for_day"
                | "calculated"
        )
    }

    pub(super) fn fill(
        &self,
        emitter: &ExecutionEventEmitter,
        client_id: Option<ClientOrderId>,
        ts_event: UnixNanos,
    ) -> anyhow::Result<FillReport> {
        let venue_id = self.order.venue_id()?;
        Ok(FillReport::new(
            emitter.account_id(),
            instrument_id(&self.order.symbol)?,
            venue_id,
            trade_id(venue_id, self.order.filled_qty)?,
            order_side(&self.order.side)?,
            quantity(self.qty.context("Missing Alpaca fill quantity")?)?,
            report_price(self.price.context("Missing Alpaca fill price")?)?,
            Money::zero(Currency::USD()),
            LiquiditySide::NoLiquiditySide,
            client_id,
            None,
            ts_event,
            get_atomic_clock_realtime().get_time_ns(),
            None,
        ))
    }
}

#[derive(Debug)]
struct TrackedOrder {
    order: OrderAny,
    active_venue_id: Option<VenueOrderId>,
    status: OrderStatus,
    accepted: bool,
    last_update: UnixNanos,
    fills: HashSet<TradeId>,
    filled_qty: Decimal,
    filled_by_venue: HashMap<VenueOrderId, Decimal>,
}

pub(super) struct FillEvidence<'a> {
    pub(super) total: Decimal,
    pub(super) seen: &'a HashSet<TradeId>,
    pub(super) by_venue: &'a HashMap<VenueOrderId, Decimal>,
}

#[derive(Debug, Default)]
struct ActiveOrders {
    current: HashMap<ClientOrderId, Option<VenueOrderId>>,
    superseded: HashSet<VenueOrderId>,
}

#[derive(Debug)]
struct TerminalOrder {
    venue_id: Option<VenueOrderId>,
    fills: HashSet<TradeId>,
}

#[derive(Debug)]
struct DeferredClose {
    order: BrokerOrder,
    // Only needed until the tracked order accounts for the queued executions
    delivered: FillCoverage,
}

pub(super) fn cached_fill_quantities(order: &OrderAny) -> HashMap<VenueOrderId, Decimal> {
    let mut quantities = HashMap::<_, Decimal>::new();
    let mut fills = HashSet::new();
    let mut voids = HashSet::new();

    // Count each execution once and subtract only its latest cumulative void
    for event in order.events_ref().iter().rev() {
        match event {
            OrderEventAny::Filled(fill) if fills.insert(fill.trade_id) => {
                *quantities.entry(fill.venue_order_id).or_default() += fill.last_qty.as_decimal();
            }
            OrderEventAny::FillVoided(voided) if voids.insert(voided.trade_id) => {
                *quantities.entry(voided.venue_order_id).or_default() -=
                    voided.voided_qty.as_decimal();
            }
            _ => {}
        }
    }
    quantities
}

fn can_compact(order: &OrderAny) -> bool {
    // Groups and spreads still use the order definition to resolve legs and late updates
    order.order_list_id().is_none()
        && order.contingency_type().is_none()
        && order.parent_order_id().is_none()
        && order.linked_order_ids().is_none_or(<[_]>::is_empty)
        && !option_spread::is_spread(order.instrument_id())
}

impl TrackedOrder {
    fn remember_fill(&mut self, fill: &FillReport) -> bool {
        self.record_fill(
            fill.trade_id,
            fill.venue_order_id,
            fill.last_qty,
            fill.ts_event,
        )
    }

    fn record_fill(
        &mut self,
        trade_id: TradeId,
        venue_id: VenueOrderId,
        quantity: Quantity,
        ts_event: UnixNanos,
    ) -> bool {
        if !self.fills.insert(trade_id) {
            return false;
        }
        let quantity = quantity.as_decimal();
        self.filled_qty += quantity;
        *self.filled_by_venue.entry(venue_id).or_default() += quantity;
        if self.active_venue_id.is_none_or(|active| active == venue_id) {
            self.last_update = self.last_update.max(ts_event);
        }
        true
    }

    fn accept(
        &mut self,
        venue_id: VenueOrderId,
        ts_event: UnixNanos,
        emitter: &ExecutionEventEmitter,
    ) {
        if !self.accepted {
            emitter.emit_order_accepted(&self.order, venue_id, ts_event);
            self.accepted = true;
        }
        self.status = OrderStatus::Accepted;
    }

    fn set_status(&mut self, status: OrderStatus, active: &mut ActiveOrders) {
        if status.is_closed() {
            active.current.remove(&self.order.client_order_id());
        }
        self.status = status;
    }

    fn accepts_snapshot(&self, order: &BrokerOrder, report: &OrderStatusReport) -> bool {
        if self.status.is_closed() || report.ts_last < self.last_update {
            return false;
        }

        // Break timestamp ties with confirmed fills on the same order
        if report.ts_last == self.last_update
            && self.status == OrderStatus::PartiallyFilled
            && !report.order_status.is_closed()
            && self.active_venue_id == Some(report.venue_order_id)
            && order.supports_fill_recovery(self.active_venue_id)
        {
            return order.filled_qty >= self.filled_qty;
        }

        true
    }

    fn set_venue_id(&mut self, venue_id: VenueOrderId, active: &mut ActiveOrders) {
        if let Some(previous) = self.active_venue_id.replace(venue_id)
            && previous != venue_id
        {
            active.superseded.insert(previous);
        }
        if let Some(id) = active.current.get_mut(&self.order.client_order_id()) {
            *id = Some(venue_id);
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct OrderState {
    pub(super) startup: StartupFills,
    tracked: AHashMap<ClientOrderId, TrackedOrder>,
    terminal: AHashMap<ClientOrderId, TerminalOrder>,
    active: ActiveOrders,
    combos: HashSet<ClientOrderId>,
    venue_client_ids: AHashMap<VenueOrderId, ClientOrderId>,
    broker_client_ids: HashMap<String, ClientOrderId>,
    advanced_instructions: HashMap<VenueOrderId, Value>,
    pending_advanced_instructions: HashMap<String, Value>,
    pending_groups: HashMap<OrderListId, (ClientOrderId, &'static str)>,
    cancels: cancels::CancelState,
    deferred_group_updates: Vec<TradeUpdate>,
    deferred_external_closes:
        FifoCacheMap<VenueOrderId, Box<DeferredClose>, MAX_DEFERRED_EXTERNAL_CLOSES>,
    pub(super) fill_gap_ready: Arc<Notify>,
}

impl OrderState {
    pub(super) fn restore<'a>(&mut self, orders: impl Iterator<Item = &'a OrderAny>) {
        self.deferred_external_closes.clear();
        let mut groups = HashMap::<OrderListId, Vec<&OrderAny>>::new();
        for order in orders {
            if let Some(list) = order.order_list_id() {
                groups.entry(list).or_default().push(order);
            }
            if !order.is_closed()
                || can_compact(order)
                || option_spread::is_spread(order.instrument_id())
            {
                self.register(order);
            }
        }
        for members in groups.values() {
            let pending = OrderGroup::from_orders(members.iter().copied())
                .ok()
                .filter(|group| {
                    members.iter().any(|order| {
                        order.client_order_id() != group.root.client_order_id()
                            && self.active.current.get(&order.client_order_id()) == Some(&None)
                    })
                });
            for order in members.iter().copied().filter(|order| order.is_closed()) {
                // Only an unresolved group needs the full definitions of its closed members.
                if pending.is_some() || order.venue_order_id().is_some() {
                    self.register_cached(order, pending.is_none());
                }
            }
            if let Some(group) = pending {
                self.begin_group(group.list, group.root.client_order_id(), group.class);
            }
        }
    }

    pub(super) fn register(&mut self, order: &OrderAny) {
        self.register_cached(order, can_compact(order));
        if let Some(venue) = order.venue_order_id() {
            self.notify_external_close(venue);
        }
    }

    fn notify_external_close(&self, venue: VenueOrderId) {
        if self.deferred_external_closes.contains_key(&venue) {
            self.fill_gap_ready.notify_one();
        }
    }

    pub(super) fn observe_reconciled_order(&mut self, order: &OrderAny, event: &OrderEventAny) {
        let id = order.client_order_id();
        let Some(venue_id) = order.venue_order_id() else {
            return;
        };

        if self.client_for(venue_id) != Some(id) || option_spread::is_spread(order.instrument_id())
        {
            return;
        }

        // External replacement history starts with acceptance of the oldest UUID.
        // LiveNode registers the working order after applying all successors.
        if matches!(event, OrderEventAny::Accepted(_))
            && !self.is_superseded(venue_id)
            && event.venue_order_id() == Some(venue_id)
            && order.is_open()
        {
            self.register(order);
            return;
        }

        // Reports queued before registration can still apply fills or close the order
        if let Some(tracked) = self.tracked.get_mut(&id)
            && tracked.active_venue_id == Some(venue_id)
        {
            if let OrderEventAny::Filled(fill) = event {
                tracked.record_fill(
                    fill.trade_id,
                    fill.venue_order_id,
                    fill.last_qty,
                    fill.ts_event,
                );
            } else if event.venue_order_id() != Some(venue_id) {
                return;
            }
            if !tracked.status.is_closed() {
                tracked.set_status(order.status(), &mut self.active);
            }
            self.compact_terminal(id);
            self.notify_external_close(venue_id);
        } else if let OrderEventAny::Filled(fill) = event
            && let Some(terminal) = self.terminal.get_mut(&id)
        {
            terminal.fills.insert(fill.trade_id);
        }
    }

    fn register_cached(&mut self, order: &OrderAny, compact_closed: bool) {
        let client_id = order.client_order_id();
        self.broker_client_ids
            .insert(client_id.to_string(), client_id);
        let venue_id = order.venue_order_id();
        for previous in order.venue_order_ids() {
            if Some(*previous) == venue_id {
                self.bind_venue_id(*previous, client_id);
            } else {
                self.bind_predecessor(*previous, client_id);
            }
        }
        let entry = self.tracked.entry(client_id).and_modify(|tracked| {
            tracked.accepted |= order.ts_accepted().is_some();
        });
        if let Entry::Vacant(entry) = entry {
            if order.is_closed() && compact_closed {
                self.terminal
                    .entry(client_id)
                    .or_insert_with(|| TerminalOrder {
                        venue_id,
                        fills: order.trade_ids().into_iter().copied().collect(),
                    });
                return;
            }
            if !order.is_closed() && self.terminal.contains_key(&client_id) {
                return;
            }
            let mut fills: HashSet<_> = order.trade_ids().into_iter().copied().collect();
            if let Some(terminal) = self.terminal.remove(&client_id) {
                fills.extend(terminal.fills);
            }
            if !order.is_closed() {
                self.active.current.insert(client_id, venue_id);
            }
            if option_spread::is_spread(order.instrument_id()) {
                self.combos.insert(client_id);
            }
            let filled_by_venue = cached_fill_quantities(order);
            entry.insert(TrackedOrder {
                status: order.status(),
                accepted: order.ts_accepted().is_some(),
                active_venue_id: venue_id,
                last_update: order.ts_last(),
                fills,
                filled_qty: order.filled_qty().as_decimal(),
                filled_by_venue,
                order: order.clone(),
            });
        }
    }

    fn compact_terminal(&mut self, client_id: ClientOrderId) {
        if let Entry::Occupied(entry) = self.tracked.entry(client_id)
            && entry.get().status.is_closed()
            && can_compact(&entry.get().order)
        {
            let order = entry.remove();
            self.terminal.insert(
                client_id,
                TerminalOrder {
                    venue_id: order.active_venue_id,
                    fills: order.fills,
                },
            );
        }
    }

    pub(super) fn bind_venue_id(&mut self, venue_id: VenueOrderId, client_id: ClientOrderId) {
        self.venue_client_ids.insert(venue_id, client_id);
    }

    pub(super) fn bind_predecessor(&mut self, venue: VenueOrderId, client: ClientOrderId) {
        self.deferred_external_closes.remove(&venue);
        self.active.superseded.insert(venue);
        self.bind_venue_id(venue, client);
    }

    pub(super) fn register_alias(&mut self, broker_id: String, client_id: ClientOrderId) {
        self.broker_client_ids.insert(broker_id, client_id);
    }

    pub(super) fn stage_advanced_instructions(
        &mut self,
        broker_client_id: String,
        instructions: Value,
    ) {
        self.pending_advanced_instructions
            .insert(broker_client_id, instructions);
    }

    pub(super) fn forget_replacement_request(&mut self, alias: &str) {
        self.broker_client_ids.remove(alias);
        self.forget_advanced_request(alias);
    }

    pub(super) fn forget_advanced_request(&mut self, broker_client_id: &str) {
        self.pending_advanced_instructions.remove(broker_client_id);
    }

    pub(super) fn submit_failed(
        &mut self,
        client_ids: impl IntoIterator<Item = ClientOrderId>,
        failure: CommandFailure,
        emitter: &ExecutionEventEmitter,
    ) {
        let reason = match failure {
            CommandFailure::NotSent(reason) | CommandFailure::VenueRejected(reason) => reason,
            CommandFailure::Ambiguous(_) => return,
        };
        let ts_event = super::now();
        for id in client_ids {
            self.forget_advanced_request(id.as_str());
            self.reject_order(id, &reason, emitter, ts_event);
        }
    }

    fn reject_order(
        &mut self,
        client_id: ClientOrderId,
        reason: &str,
        emitter: &ExecutionEventEmitter,
        ts_event: UnixNanos,
    ) {
        if let Some(tracked) = self.tracked.get_mut(&client_id)
            && !tracked.status.is_closed()
        {
            tracked.set_status(OrderStatus::Rejected, &mut self.active);
            emitter.emit_order_rejected(&tracked.order, reason, ts_event, false);
            self.compact_terminal(client_id);
            self.resolve_terminal_cancel(client_id);
        }
    }

    pub(super) fn advanced_instructions(&self, venue_id: VenueOrderId) -> Option<&Value> {
        self.advanced_instructions.get(&venue_id)
    }

    pub(super) fn remember_advanced_instructions(
        &mut self,
        order: &BrokerOrder,
    ) -> anyhow::Result<()> {
        let staged = self
            .pending_advanced_instructions
            .remove(&order.client_order_id);
        let reported = order
            .advanced_instructions
            .as_ref()
            .filter(|instructions| instructions["algorithm"].is_string());
        if let Some(instructions) = reported.cloned().or(staged) {
            self.advanced_instructions
                .insert(order.venue_id()?, instructions);
        } else if let Some(replaces) = &order.replaces
            && let Some(original) = self
                .advanced_instructions
                .get(&VenueOrderId::new_checked(replaces)?)
                .cloned()
        {
            // The broker can omit preserved instructions on a replacement
            self.advanced_instructions
                .entry(order.venue_id()?)
                .or_insert(original);
        }
        Ok(())
    }

    pub(super) fn active_order_id(
        &self,
        order: &OrderAny,
        command_id: Option<VenueOrderId>,
    ) -> anyhow::Result<VenueOrderId> {
        self.venue_for(order.client_order_id())
            .or(order.venue_order_id())
            .or(command_id)
            .context("Alpaca order has no active broker order ID")
    }

    pub(super) fn venue_for(&self, client_id: ClientOrderId) -> Option<VenueOrderId> {
        self.tracked
            .get(&client_id)
            .and_then(|tracked| tracked.active_venue_id)
            .or_else(|| {
                self.terminal
                    .get(&client_id)
                    .and_then(|order| order.venue_id)
            })
    }

    pub(super) fn working_order(
        &self,
        client_id: ClientOrderId,
        venue_id: VenueOrderId,
    ) -> Option<&OrderAny> {
        self.tracked
            .get(&client_id)
            .filter(|tracked| {
                !tracked.status.is_closed()
                    && tracked
                        .active_venue_id
                        .is_none_or(|active| active == venue_id)
            })
            .map(|tracked| &tracked.order)
    }

    pub(super) fn client_for(&self, venue_id: VenueOrderId) -> Option<ClientOrderId> {
        self.venue_client_ids.get(&venue_id).copied()
    }

    pub(super) fn broker_order_client_id(
        &self,
        order: &BrokerOrder,
    ) -> anyhow::Result<Option<ClientOrderId>> {
        let current_venue_id = order.venue_id()?;
        let original_venue_id = order
            .replaces
            .as_deref()
            .map(VenueOrderId::new_checked)
            .transpose()?;
        Ok(self
            .client_for(current_venue_id)
            .or_else(|| self.broker_client_ids.get(&order.client_order_id).copied())
            .or_else(|| original_venue_id.and_then(|id| self.client_for(id))))
    }

    pub(super) fn validate_query_row(
        &self,
        row: &BrokerOrder,
        client_id: Option<ClientOrderId>,
        instrument: Option<InstrumentId>,
        require_owner: bool,
    ) -> anyhow::Result<()> {
        let venue = row.venue_id()?;
        ensure!(
            !row.unknown_notional_quantity(),
            "Alpaca notional order {venue} has unknown share quantity (status {})",
            row.status,
        );
        let bound = self.client_for(venue);
        let owner = bound.or_else(|| self.broker_client_ids.get(&row.client_order_id).copied());
        if let Some(id) = client_id {
            let matches = match owner {
                Some(owner) => owner == id,
                None => !require_owner || row.client_order_id == id.as_str(),
            };
            ensure!(
                matches,
                "Alpaca order {venue} does not match client order {id}"
            );
        }
        let previous = row
            .replaces
            .as_deref()
            .map(VenueOrderId::new_checked)
            .transpose()?;
        let previous_owner = previous.and_then(|id| self.client_for(id));
        let target = client_id.or(owner);
        ensure!(
            previous_owner
                .zip(target)
                .is_none_or(|(prior, current)| prior == current),
            "Alpaca order {venue} names a predecessor belonging to another order"
        );
        if require_owner
            && bound.is_none()
            && let Some(active) = target.or(previous_owner).and_then(|id| self.venue_for(id))
        {
            ensure!(
                previous == Some(active) && target.is_some(),
                "Alpaca order {venue} has no confirmed link to active order {active}"
            );
        }
        let tracked = target
            .or(previous_owner)
            .and_then(|id| self.tracked.get(&id))
            .map(|tracked| &tracked.order);
        if let Some(expected) = instrument.or_else(|| tracked.map(Order::instrument_id)) {
            let matches = if row.is_combo() {
                row.spread_ids()
                    .is_some_and(|(buy, sell)| match tracked.map(Order::order_side) {
                        Some(OrderSide::Buy) => expected == buy,
                        Some(OrderSide::Sell) => expected == sell,
                        None => expected == buy || expected == sell,
                    })
            } else {
                instrument_id(&row.symbol)? == expected
                    && tracked.is_none_or(|order| {
                        order_side(&row.side).is_ok_and(|side| side == order.order_side())
                    })
            };
            ensure!(
                matches && tracked.is_none_or(|order| order.instrument_id() == expected),
                "Alpaca order {venue} does not match queried instrument {expected}"
            );
        }
        Ok(())
    }

    pub(super) fn confirm_replacement(
        &mut self,
        order: &BrokerOrder,
        emitter: &ExecutionEventEmitter,
        stream_time: Option<UnixNanos>,
    ) -> anyhow::Result<()> {
        let Some(predecessor) = order.confirmed_predecessor() else {
            return Ok(());
        };
        self.bind_replacement(order, predecessor, emitter, stream_time)
    }

    pub(super) fn bind_replacement(
        &mut self,
        order: &BrokerOrder,
        predecessor: &str,
        emitter: &ExecutionEventEmitter,
        stream_time: Option<UnixNanos>,
    ) -> anyhow::Result<()> {
        if !(order.supported() || order.is_combo()) {
            return Ok(());
        }
        let Some(client_id) = self.broker_order_client_id(order)? else {
            return Ok(());
        };
        let Some(tracked) = self.tracked.get_mut(&client_id) else {
            return Ok(());
        };
        let venue_id = order.venue_id()?;
        if tracked.status.is_closed()
            || tracked
                .active_venue_id
                .is_none_or(|active| active == venue_id || active.as_str() != predecessor)
        {
            return Ok(());
        }
        let combo = order.is_combo().then_some(&tracked.order);
        let report = order.to_report_for(
            emitter.account_id(),
            Some(client_id),
            super::now(),
            combo.map(Into::into),
        )?;
        ensure!(
            report.instrument_id == tracked.order.instrument_id()
                && report.order_side == Some(tracked.order.order_side()),
            "Alpaca replacement {venue_id} does not match order {client_id}",
        );
        tracked.set_venue_id(venue_id, &mut self.active);
        self.venue_client_ids.insert(venue_id, client_id);
        emitter.emit_order_updated(
            &tracked.order,
            venue_id,
            report.quantity,
            report.price,
            report.trigger_price,
            None,
            stream_time.unwrap_or(report.ts_last),
        );
        Ok(())
    }

    pub(super) fn combo_order(&self, order: &BrokerOrder) -> anyhow::Result<Option<&OrderAny>> {
        if !order.is_combo() {
            return Ok(None);
        }
        Ok(self
            .broker_order_client_id(order)?
            .and_then(|id| self.tracked.get(&id))
            .map(|tracked| &tracked.order)
            .filter(|order| option_spread::is_spread(order.instrument_id())))
    }

    pub(super) fn combo_orders(
        &self,
        instrument: Option<InstrumentId>,
        venue_id: Option<VenueOrderId>,
        start: Option<UnixNanos>,
    ) -> Vec<(ClientOrderId, Option<VenueOrderId>)> {
        self.combos
            .iter()
            .filter_map(|client_id| {
                let tracked = &self.tracked[client_id];
                let id = tracked.order.instrument_id();
                (instrument.is_none_or(|instrument| instrument == id)
                    && venue_id.is_none_or(|venue_id| tracked.active_venue_id == Some(venue_id))
                    && start
                        .is_none_or(|ts| tracked.last_update >= ts || !tracked.status.is_closed()))
                .then_some((*client_id, tracked.active_venue_id))
            })
            .collect()
    }

    pub(super) fn ensure_group_resolved(&self, order: &BrokerOrder) -> anyhow::Result<()> {
        ensure!(
            !self.unresolved_group_child(order)?,
            "Cannot identify the local Alpaca group member for venue order {}",
            order.id,
        );
        Ok(())
    }

    pub(super) fn is_superseded(&self, venue_id: VenueOrderId) -> bool {
        self.active.superseded.contains(&venue_id)
    }

    pub(super) fn order_report(
        &self,
        order: &BrokerOrder,
        account_id: AccountId,
        client_id: Option<ClientOrderId>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.ensure_group_resolved(order)?;
        let combo = self.combo_order(order)?;
        if (!order.supported() && combo.is_none()) || self.is_superseded(order.venue_id()?) {
            order.warn_unknown_quantity();
            return Ok(None);
        }
        let client_id = client_id.or(self.broker_order_client_id(order)?);
        if order.replaces.is_some()
            && order.confirmed_predecessor().is_none()
            && let Some(active) = client_id.and_then(|id| self.venue_for(id))
            && active != order.venue_id()?
        {
            return Ok(None);
        }
        Ok(Some(order.to_report_for(
            account_id,
            Some(order.report_client_id(client_id)?),
            ts_init,
            combo.map(Into::into),
        )?))
    }

    pub(super) fn handle_combo(
        &mut self,
        snapshot: &BrokerOrder,
        emitter: &ExecutionEventEmitter,
        stream_time: Option<UnixNanos>,
    ) -> anyhow::Result<()> {
        if snapshot.status == "replaced"
            || (snapshot.replaced_by.is_some() && snapshot.status != "filled")
        {
            return Ok(());
        }
        self.confirm_replacement(snapshot, emitter, stream_time)?;
        let Some(order) = self.combo_order(snapshot)? else {
            return Ok(());
        };
        let client_id = order.client_order_id();
        let venue_id = snapshot.venue_id()?;
        let status = parse_order_status(&snapshot.status)?;
        let tracked = self
            .tracked
            .get_mut(&client_id)
            .context("Missing Alpaca combo order")?;
        if tracked.status.is_closed() {
            return Ok(());
        }
        if tracked.active_venue_id.is_some_and(|id| id != venue_id) {
            // Ignore stale or unconfirmed snapshots. A known predecessor's fill still counts.
            if status != OrderStatus::Filled
                || self.venue_client_ids.get(&venue_id) != Some(&client_id)
            {
                return Ok(());
            }
        } else {
            self.venue_client_ids.insert(venue_id, client_id);
            tracked.set_venue_id(venue_id, &mut self.active);
        }
        let filled = if status == OrderStatus::Filled {
            let ts_init = get_atomic_clock_realtime().get_time_ns();
            let order = &tracked.order;
            let parent = combos::parent_fill(snapshot, order, emitter.account_id(), ts_init)
                .context(combos::IncompleteFill)?;
            let legs = combos::leg_fills(snapshot, order, emitter.account_id(), ts_init)
                .context(combos::IncompleteFill)?;
            Some((parent, legs))
        } else {
            None
        };

        let ts_event = stream_time.map_or_else(|| snapshot.last_update_time(), Ok)?;
        if matches!(
            tracked.status,
            OrderStatus::Initialized | OrderStatus::Submitted
        ) && matches!(
            status,
            OrderStatus::Accepted
                | OrderStatus::PendingCancel
                | OrderStatus::Filled
                | OrderStatus::Expired
        ) {
            // An expiry can be the first confirmation, but its timestamp is the close time
            let ts_accepted = match stream_time {
                Some(ts) if status != OrderStatus::Expired => ts,
                _ => snapshot.accepted_time()?,
            };
            tracked.accept(venue_id, ts_accepted, emitter);
        }
        let order = &tracked.order;
        tracked.last_update = tracked.last_update.max(ts_event);
        match status {
            OrderStatus::Filled => {
                let (parent, legs) = filled.context("Missing Alpaca combo fill")?;
                for leg in legs {
                    emitter.try_send_order_event(OrderEventAny::Filled(leg))?;
                }
                emitter.emit_order_filled(
                    order,
                    venue_id,
                    None,
                    parent.trade_id,
                    parent.last_qty,
                    parent.last_px,
                    Currency::USD(),
                    Some(parent.commission),
                    LiquiditySide::NoLiquiditySide,
                    parent.ts_event,
                );
                tracked.set_status(OrderStatus::Filled, &mut self.active);
            }
            OrderStatus::Canceled => {
                emitter.emit_order_canceled(order, Some(venue_id), ts_event);
                tracked.set_status(status, &mut self.active);
            }
            OrderStatus::Expired => {
                emitter.emit_order_expired(order, Some(venue_id), ts_event);
                tracked.set_status(status, &mut self.active);
            }
            OrderStatus::Rejected => {
                self.reject_order(
                    client_id,
                    "Alpaca rejected the option combo",
                    emitter,
                    ts_event,
                );
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn tracked_instrument(&self, client: ClientOrderId) -> InstrumentId {
        self.tracked[&client].order.instrument_id()
    }

    pub(super) fn active_orders(&self) -> Vec<(ClientOrderId, Option<VenueOrderId>)> {
        self.active
            .current
            .iter()
            .map(|(&client_id, &venue_id)| (client_id, venue_id))
            .collect()
    }

    pub(super) fn apply_snapshot(
        &mut self,
        order: &BrokerOrder,
        report: &OrderStatusReport,
    ) -> anyhow::Result<()> {
        self.remember_advanced_instructions(order)?;
        if let Some(client_id) = report.client_order_id {
            self.bind_venue_id(report.venue_order_id, client_id);
            if let Some(tracked) = self.tracked.get_mut(&client_id)
                && tracked.accepts_snapshot(order, report)
            {
                if let Some(previous) = order.confirmed_predecessor() {
                    let previous = VenueOrderId::new_checked(previous)?;
                    self.active.superseded.insert(previous);
                    self.venue_client_ids.insert(previous, client_id);
                }
                tracked.set_venue_id(report.venue_order_id, &mut self.active);
                tracked.last_update = report.ts_last;
                tracked.set_status(report.order_status, &mut self.active);
                if report.order_status.is_closed() {
                    self.compact_terminal(client_id);
                }
            }
        }
        self.observe_cancel(order)
    }

    // Confirmed working reports handed to reconciliation cover acceptance too.
    pub(super) fn remember_report_acceptance(&mut self, report: &OrderStatusReport) {
        if matches!(
            report.order_status,
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        ) && let Some(tracked) = report
            .client_order_id
            .and_then(|id| self.tracked.get_mut(&id))
        {
            tracked.accepted = true;
        }
    }

    pub(super) fn has_fill(&self, fill: &FillReport) -> bool {
        fill.client_order_id.is_some_and(|id| {
            self.tracked
                .get(&id)
                .is_some_and(|order| order.fills.contains(&fill.trade_id))
                || self
                    .terminal
                    .get(&id)
                    .is_some_and(|order| order.fills.contains(&fill.trade_id))
        })
    }

    pub(super) fn remember_fill(&mut self, fill: &FillReport) {
        if let Some(client_id) = fill.client_order_id {
            if let Some(tracked) = self.tracked.get_mut(&client_id) {
                tracked.remember_fill(fill);
            } else if let Some(terminal) = self.terminal.get_mut(&client_id) {
                terminal.fills.insert(fill.trade_id);
            }
        }
    }

    pub(super) fn fill_evidence(&self, report: &OrderStatusReport) -> Option<FillEvidence<'_>> {
        let tracked = self.tracked.get(&report.client_order_id?)?;
        (!tracked.status.is_closed()
            && tracked.active_venue_id.is_some()
            && tracked.order.instrument_id() == report.instrument_id
            && tracked.order.order_side() == report.order_side?)
            .then_some(FillEvidence {
                total: tracked.filled_qty,
                seen: &tracked.fills,
                by_venue: &tracked.filled_by_venue,
            })
    }

    pub(super) fn begin_group(
        &mut self,
        list: OrderListId,
        root: ClientOrderId,
        class: &'static str,
    ) {
        self.pending_groups.insert(list, (root, class));
    }

    pub(super) fn has_pending_groups(&self) -> bool {
        !self.pending_groups.is_empty()
    }

    pub(super) fn pending_group_roots(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<(ClientOrderId, Option<VenueOrderId>)> {
        self.pending_groups
            .values()
            .filter_map(|(root, _)| {
                let tracked = &self.tracked[root];
                instrument_id
                    .is_none_or(|id| id == tracked.order.instrument_id())
                    .then_some((*root, tracked.active_venue_id))
            })
            .collect()
    }

    pub(super) fn pending_group_root(&self, id: ClientOrderId) -> Option<ClientOrderId> {
        let list = self.tracked.get(&id)?.order.order_list_id()?;
        self.pending_groups.get(&list).map(|(root, _)| *root)
    }

    pub(super) fn forget_group(&mut self, root: ClientOrderId) {
        if let Some(list) = self
            .tracked
            .get(&root)
            .and_then(|tracked| tracked.order.order_list_id())
        {
            self.pending_groups.remove(&list);
        }
    }

    fn possible_group_child(&self, order: &BrokerOrder) -> bool {
        self.pending_groups.values().any(|(root, class)| {
            order.order_class.as_deref() == Some(*class)
                && order.symbol == self.tracked[root].order.instrument_id().symbol.as_str()
        })
    }

    pub(super) fn unresolved_group_child(&self, order: &BrokerOrder) -> anyhow::Result<bool> {
        Ok(self.possible_group_child(order) && self.broker_order_client_id(order)?.is_none())
    }

    pub(super) fn replay_group_updates(&mut self, emitter: &ExecutionEventEmitter) {
        self.replay_group_updates_in(emitter, &StartupScope::All);
    }

    pub(super) fn replay_group_updates_in(
        &mut self,
        emitter: &ExecutionEventEmitter,
        scope: &StartupScope,
    ) {
        for update in std::mem::take(&mut self.deferred_group_updates) {
            if !scope.includes_symbol(&update.order.symbol) {
                self.deferred_group_updates.push(update);
                continue;
            }

            match self.handle(&update, emitter) {
                Ok(true) => {
                    // Only the private stream owns the pending fills and their read deadlines.
                    self.deferred_group_updates.push(update);
                    self.fill_gap_ready.notify_one();
                }
                Ok(false) => {}
                Err(e) => log::warn!("Invalid deferred Alpaca update: {e:#}"),
            }
        }
    }

    /// Bound updates have already emitted their trades. Only their closing rows need recovery.
    pub(super) fn take_fill_gaps(&mut self, scope: &StartupScope) -> Vec<BrokerOrder> {
        self.deferred_group_updates
            .extract_if(.., |update| {
                scope.includes_symbol(&update.order.symbol)
                    && update
                        .order
                        .venue_id()
                        .is_ok_and(|id| self.venue_client_ids.contains_key(&id))
            })
            .map(|update| update.order)
            .collect()
    }

    /// Releases only registered orders, leaving filtered orders outside the recovery budget.
    pub(super) fn take_registered_closes(&mut self) -> Vec<BrokerOrder> {
        let mut ready: Vec<_> = self
            .deferred_external_closes
            .iter()
            .filter_map(|(&venue, close)| {
                let client = self.client_for(venue)?;
                let current = self.venue_for(client)?;

                // Acceptance can reach us before the engine has drained our bundled fills
                if current == venue
                    && let Some(tracked) = self.tracked.get(&client)
                    && !close.delivered.seen.is_subset(&tracked.fills)
                {
                    return None;
                }
                Some((venue, client))
            })
            .collect();
        ready.sort_unstable();
        ready
            .into_iter()
            .filter_map(|(venue, client)| {
                let close = self.deferred_external_closes.remove(&venue)?;
                self.working_order(client, venue)?;
                Some(close.order)
            })
            .collect()
    }

    pub(super) fn external_close_report(
        &self,
        venue: VenueOrderId,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let Some(close) = self.deferred_external_closes.get(&venue) else {
            return Ok(None);
        };
        self.order_report(&close.order, emitter.account_id(), None, super::now())
    }

    /// Pairs executions received before registration with the original closing status.
    pub(super) fn publish_external_close(
        &mut self,
        report: OrderStatusReport,
        mut fills: Vec<FillReport>,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let venue = report.venue_order_id;
        let close = self
            .deferred_external_closes
            .get_mut(&venue)
            .context("Missing Alpaca external close")?;

        // Commit coverage only after the engine queue accepts the report
        let mut delivered = close.delivered.clone();
        delivered.retain_new(&report, &mut fills, |fill| fill.venue_order_id == venue);
        if fills.is_empty() {
            return Ok(());
        }
        emitter
            .try_send_execution_report(ExecutionReport::OrderWithFills(Box::new(report), fills))?;
        if delivered.by_venue[&venue] >= close.order.filled_qty {
            self.deferred_external_closes.remove(&venue);
        } else {
            close.delivered = delivered;
        }
        Ok(())
    }

    pub(super) fn bind_group(
        &mut self,
        root_id: ClientOrderId,
        root: &BrokerOrder,
    ) -> anyhow::Result<()> {
        self.bind_group_for(root_id, root, None)
    }

    pub(super) fn bind_group_for(
        &mut self,
        root_id: ClientOrderId,
        root: &BrokerOrder,
        target: Option<(ClientOrderId, VenueOrderId)>,
    ) -> anyhow::Result<()> {
        let local_root = &self
            .tracked
            .get(&root_id)
            .context("Missing Alpaca group root")?
            .order;
        let list = local_root
            .order_list_id()
            .context("Missing Alpaca order list ID")?;
        let Some((expected_root, class)) = self.pending_groups.get(&list) else {
            return Ok(());
        };
        ensure!(
            *expected_root == root_id
                && self.broker_order_client_id(root)? == Some(root_id)
                && root.order_class.as_deref() == Some(*class),
            "Unexpected Alpaca order-list root",
        );
        let links = local_root
            .linked_order_ids()
            .context("Missing Alpaca group links")?;
        let legs = root
            .legs
            .as_deref()
            .context("Alpaca order-list response omitted legs")?;
        ensure!(
            legs.len() == links.len(),
            "Alpaca order-list leg count does not match"
        );
        let mut bindings = vec![(root, root_id, root.venue_id()?)];
        for leg in legs {
            let kind = super::orders::parse_order_type(&leg.order_type)?;
            let child = links
                .iter()
                .copied()
                .find(|id| {
                    self.tracked
                        .get(id)
                        .is_some_and(|tracked| tracked.order.order_type() == kind)
                })
                .context("Alpaca order-list leg did not match a Nautilus order")?;
            bindings.push((leg, child, leg.venue_id()?));
        }
        for (index, (broker, id, venue)) in bindings.iter().enumerate() {
            let tracked = &self.tracked[id];
            ensure!(
                broker.supported()
                    && broker.symbol == tracked.order.instrument_id().symbol.as_str()
                    && order_side(&broker.side)? == tracked.order.order_side()
                    && super::orders::parse_order_type(&broker.order_type)?
                        == tracked.order.order_type()
                    && !broker.client_order_id.is_empty()
                    && tracked.active_venue_id.is_none_or(|active| {
                        active == *venue || broker.confirmed_predecessor() == Some(active.as_str())
                    })
                    && self
                        .broker_order_client_id(broker)?
                        .is_none_or(|active| active == *id)
                    && self
                        .broker_client_ids
                        .get(&broker.client_order_id)
                        .is_none_or(|active| active == id)
                    && !bindings[..index].iter().any(|(seen, seen_id, seen_venue)| {
                        seen_id == id
                            || seen_venue == venue
                            || seen.client_order_id == broker.client_order_id
                    }),
                "Conflicting Alpaca order-list member identity",
            );
        }
        if let Some((member, venue)) = target {
            ensure!(
                bindings
                    .iter()
                    .any(|(_, id, bound)| *id == member && *bound == venue),
                "Alpaca group {root_id} did not confirm venue order {venue} for {member}"
            );
        }
        for (broker, id, venue) in bindings {
            self.bind_venue_id(venue, id);
            self.register_alias(broker.client_order_id.clone(), id);
            if let Some(tracked) = self.tracked.get_mut(&id) {
                tracked.set_venue_id(venue, &mut self.active);
            }
            self.observe_order_cancel(id, broker)?;
        }
        self.pending_groups.remove(&list);
        Ok(())
    }

    /// Returns true when a terminal update needs additional executions.
    pub(super) fn handle(
        &mut self,
        update: &TradeUpdate,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<bool> {
        let replacement_rejected = match update.event.as_str() {
            "order_replace_rejected" => true,
            "rejected" if update.order.replaces.is_some() => {
                let venue = update.order.venue_id()?;
                self.client_for(venue).and_then(|id| self.venue_for(id)) != Some(venue)
            }
            _ => false,
        };
        if replacement_rejected {
            let alias = &update.order.client_order_id;
            if let Some(id) = self.broker_client_ids.get(alias).copied() {
                self.reject_replacement(
                    id,
                    alias,
                    "Alpaca trade stream rejected the replace",
                    update.ts_event()?,
                    emitter,
                );
            } else {
                log::debug!("Unmatched Alpaca replacement rejection for client order ID {alias}");
            }
            return Ok(false);
        }
        let needs_fills = self.handle_update(update, emitter)?;

        // A broker close ends a waiting cancel even while its fills are outstanding
        self.observe_cancel(&update.order)?;
        Ok(needs_fills)
    }

    fn handle_update(
        &mut self,
        update: &TradeUpdate,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<bool> {
        if update.order.is_combo() {
            let ts_event = update.ts_event()?;
            if update.event == "order_cancel_rejected" {
                if let Some(order) = self.combo_order(&update.order)? {
                    emitter.emit_order_cancel_rejected(
                        order,
                        Some(update.order.venue_id()?),
                        "Alpaca trade stream rejected the combo cancel",
                        ts_event,
                        None,
                    );
                }
                return Ok(false);
            }
            return self
                .handle_combo(&update.order, emitter, Some(ts_event))
                .map(|()| false);
        }
        if !update.order.supported() {
            update.order.warn_unknown_quantity();
            return Ok(false);
        }

        self.remember_advanced_instructions(&update.order)?;
        let client_id = self.broker_order_client_id(&update.order)?;
        if client_id.is_none() && self.possible_group_child(&update.order) {
            // An exact nested lookup is required before attributing a broker-generated ID
            if self.deferred_group_updates.len() < MAX_DEFERRED_GROUP_UPDATES {
                self.deferred_group_updates.push(update.clone());
            } else {
                log::warn!("Alpaca unresolved order group update buffer is full");
            }
            return Ok(false);
        }

        let venue_id = update.order.venue_id()?;
        let ts_event = update.ts_event()?;
        self.confirm_replacement(&update.order, emitter, Some(ts_event))?;

        // Registration may have finished before the stream drains its notification
        if let Some(close) = self.deferred_external_closes.get(&venue_id) {
            if update.is_cancel_or_expiry() && update.order.repeats_close(&close.order) {
                return Ok(false);
            }
            if update.is_fill()
                && let Some(report) = self.external_close_report(venue_id, emitter)?
            {
                let fill = update.fill(emitter, report.client_order_id, ts_event)?;
                self.startup.record(&update.order, &fill);
                self.publish_external_close(report, vec![fill], emitter)?;
            }
            return Ok(false);
        }
        let Some((client_id, tracked)) =
            client_id.and_then(|id| self.tracked.get_mut(&id).map(|tracked| (id, tracked)))
        else {
            if let Some(id) = client_id
                && let Some(terminal) = self.terminal.get_mut(&id)
            {
                self.venue_client_ids.insert(venue_id, id);
                if update.is_fill() {
                    let fill = update.fill(emitter, Some(id), ts_event)?;
                    if terminal.fills.insert(fill.trade_id) {
                        emitter.send_fill_report(fill);
                    }
                }
                return Ok(false);
            }
            if matches!(
                update.event.as_str(),
                "pending_new" | "pending_replace" | "replaced"
            ) || (update.event == "pending_cancel" && !update.order.supports_fill_recovery(None))
            {
                return Ok(false);
            }
            // Earlier partial fills could not be published without the total share count.
            // Recover the complete activity list instead of sending just the last execution.
            if update.order.is_notional()
                && (!update.is_fill() || update.qty != Some(update.order.filled_qty))
            {
                return Ok(true);
            }
            let report = update.order.to_report(
                emitter.account_id(),
                Some(update.order.report_client_id(client_id)?),
                get_atomic_clock_realtime().get_time_ns(),
            )?;
            if update.is_fill() {
                let fill = update.fill(emitter, report.client_order_id, ts_event)?;
                self.startup.record(&update.order, &fill);
                emitter.send_order_with_fills(report, vec![fill]);
            } else if update.is_cancel_or_expiry()
                && update.order.filled_qty > Decimal::ZERO
                && update.order.supports_fill_recovery(None)
                && !self.is_superseded(venue_id)
            {
                // The engine accepts the order but defers its close until it has real executions
                emitter.try_send_execution_report(ExecutionReport::Order(Box::new(report)))?;
                self.deferred_external_closes.insert(
                    venue_id,
                    Box::new(DeferredClose {
                        order: update.order.clone(),
                        delivered: FillCoverage::default(),
                    }),
                );
            } else {
                emitter.send_order_status_report(report);
            }
            return Ok(false);
        };

        self.venue_client_ids.insert(venue_id, client_id);
        let fill = if update.is_fill() {
            Some(update.fill(emitter, Some(client_id), ts_event)?)
        } else {
            None
        };
        if tracked.status.is_closed() {
            if let Some(fill) = fill
                && tracked.fills.insert(fill.trade_id)
            {
                emitter.send_fill_report(fill);
            }
            return Ok(false);
        }

        if tracked
            .active_venue_id
            .is_some_and(|active| active != venue_id)
        {
            if let Some(fill) = fill
                && self.active.superseded.contains(&venue_id)
                && tracked.remember_fill(&fill)
            {
                self.startup.record(&update.order, &fill);
                emitter.send_fill_report(fill);
            }
            return Ok(false);
        }

        let awaiting_acceptance = tracked.active_venue_id.is_none()
            || matches!(
                tracked.status,
                OrderStatus::Initialized | OrderStatus::Submitted
            );
        // A held exit can be canceled before it ever becomes active.
        let confirms_acceptance = matches!(update.event.as_str(), "new" | "accepted")
            || update.is_fill()
            || (update.is_cancel_or_expiry()
                && tracked.order.order_list_id().is_none()
                && update.order.supports_fill_recovery(None));

        if awaiting_acceptance && confirms_acceptance {
            // The closing timestamp can be later than the executions we still need to recover
            let ts_accepted = if update.is_cancel_or_expiry() {
                update.order.accepted_time()?
            } else {
                ts_event
            };
            tracked.accept(venue_id, ts_accepted, emitter);
            tracked.set_venue_id(venue_id, &mut self.active);
        }

        if let Some(fill) = fill
            && tracked.remember_fill(&fill)
        {
            self.startup.record(&update.order, &fill);
            if self.startup.as_report(venue_id, &update.order) {
                emitter.send_fill_report(fill);
            } else {
                emitter.emit_order_filled(
                    &tracked.order,
                    venue_id,
                    None,
                    fill.trade_id,
                    fill.last_qty,
                    fill.last_px,
                    Currency::USD(),
                    Some(fill.commission),
                    LiquiditySide::NoLiquiditySide,
                    ts_event,
                );
            }
            tracked.set_status(OrderStatus::PartiallyFilled, &mut self.active);
        }
        if (update.event == "fill" || update.is_cancel_or_expiry())
            && tracked.filled_qty < update.order.filled_qty
        {
            if tracked.active_venue_id == Some(venue_id)
                && update.order.supports_fill_recovery(tracked.active_venue_id)
            {
                return Ok(true);
            }
            if update.order.replaces.is_some() {
                return Ok(false);
            }
        }
        match update.event.as_str() {
            "fill" => tracked.set_status(OrderStatus::Filled, &mut self.active),
            "canceled" if update.order.replaced_by.is_none() => {
                emitter.emit_order_canceled(&tracked.order, Some(venue_id), ts_event);
                tracked.set_status(OrderStatus::Canceled, &mut self.active);
            }
            "expired" => {
                emitter.emit_order_expired(&tracked.order, Some(venue_id), ts_event);
                tracked.set_status(OrderStatus::Expired, &mut self.active);
            }
            "rejected" => {
                self.reject_order(
                    client_id,
                    "Alpaca trade stream rejected the order",
                    emitter,
                    ts_event,
                );
                return Ok(false);
            }
            "order_cancel_rejected" => emitter.emit_order_cancel_rejected(
                &tracked.order,
                Some(venue_id),
                "Alpaca trade stream rejected the cancel",
                ts_event,
                None,
            ),
            "new" | "accepted" | "pending_new" | "pending_cancel" | "pending_replace"
            | "replaced" | "partial_fill" | "canceled" | "done_for_day" | "held" | "stopped"
            | "suspended" | "calculated" => {}
            event => anyhow::bail!("Unsupported Alpaca trade update {event}"),
        }
        if tracked.status.is_closed() {
            self.compact_terminal(client_id);
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
    use nautilus_model::{
        enums::{AccountType, ContingencyType, OrderSide, OrderType},
        events::OrderEventAny,
        identifiers::{AccountId, TraderId},
        orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{Price, Quantity},
    };
    use rstest::rstest;
    use tokio::sync::mpsc;

    use super::*;
    use crate::execution::reports::FillActivity;

    fn execution_rig() -> (
        OrderState,
        ExecutionEventEmitter,
        mpsc::UnboundedReceiver<ExecutionEvent>,
    ) {
        execution_rig_for("SPY")
    }

    fn execution_rig_for(
        symbol: &str,
    ) -> (
        OrderState,
        ExecutionEventEmitter,
        mpsc::UnboundedReceiver<ExecutionEvent>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            TraderId::from("TRADER-001"),
            AccountId::from("ALPACA-001"),
            AccountType::Cash,
            Some(Currency::USD()),
        );
        emitter.set_sender(tx);

        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .instrument_id(instrument_id(symbol).unwrap())
            .client_order_id(ClientOrderId::from("client-id"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("500.00"));
        let mut state = OrderState::default();
        state.register(&builder.build());
        (state, emitter, rx)
    }

    #[test]
    fn only_changes_to_funds_schedule_an_account_refresh() {
        for (expected, events) in [
            (
                true,
                &[
                    "accepted",
                    "pending_new",
                    "new",
                    "partial_fill",
                    "fill",
                    "pending_replace",
                    "replaced",
                    "order_replace_rejected",
                    "canceled",
                    "expired",
                    "rejected",
                    "done_for_day",
                    "calculated",
                ][..],
            ),
            (
                false,
                &["pending_cancel", "order_cancel_rejected", "unknown"][..],
            ),
        ] {
            for event in events {
                assert_eq!(
                    update(event, "new", "venue", "client").affects_account(),
                    expected,
                    "{event}"
                );
            }
        }
    }

    fn update(event: &str, status: &str, id: &str, client_id: &str) -> TradeUpdate {
        serde_json::from_value(serde_json::json!({
            "event": event,
            "timestamp": "2026-11-18T15:30:00Z",
            "qty": "1",
            "price": "500.00",
            "order": {
                "id": id,
                "client_order_id": client_id,
                "symbol": "SPY",
                "asset_class": "us_equity",
                "status": status,
                "side": "buy",
                "type": "limit",
                "time_in_force": "day",
                "qty": "1",
                "filled_qty": if event == "fill" { "1" } else { "0" },
                "limit_price": "500.00",
                "created_at": "2026-11-18T15:30:00Z",
            }
        }))
        .unwrap()
    }

    #[rstest]
    #[case::canceled("canceled")]
    #[case::expired("expired")]
    fn external_close_requires_a_fill_gap_on_the_current_order(#[case] status: &str) {
        let (mut state, emitter, mut rx) = execution_rig();
        let mut close = update(status, status, "manual", "manual-client");
        state.handle(&close, &emitter).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::Order(r)) if r.filled_qty.is_zero()
        ));
        assert!(state.deferred_external_closes.is_empty());

        close.order.id = "previous".into();
        close.order.replaced_by = Some("current".into());
        close.order.filled_qty = Decimal::new(5, 1);
        state.handle(&close, &emitter).unwrap();
        assert!(state.deferred_external_closes.is_empty());
    }

    #[rstest]
    fn failed_external_close_delivery_keeps_the_execution_replayable() {
        let (mut state, mut emitter, rx) = execution_rig();
        let mut close = update("expired", "expired", "manual", "manual-client");
        close.order.filled_qty = Decimal::new(5, 1);
        state.handle(&close, &emitter).unwrap();
        drop(rx);

        let mut partial = update(
            "partial_fill",
            "partially_filled",
            "manual",
            "manual-client",
        );
        partial.order.filled_qty = close.order.filled_qty;
        partial.qty = Some(close.order.filled_qty);
        assert!(state.handle(&partial, &emitter).is_err());

        let (tx, mut rx) = mpsc::unbounded_channel();
        emitter.set_sender(tx);
        state.handle(&partial, &emitter).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills))
                if r.order_status == OrderStatus::Expired
                    && fills.len() == 1 && fills[0].last_qty == Quantity::from("0.5")
        ));
        assert!(state.deferred_external_closes.is_empty());
    }

    #[rstest]
    fn unregistered_closes_are_bounded_and_cleared_on_restore() {
        let (mut state, emitter, mut rx) = execution_rig();
        for index in 0..=MAX_DEFERRED_EXTERNAL_CLOSES {
            let venue = format!("external-{index}");
            let mut close = update("expired", "expired", &venue, &venue);
            close.order.filled_qty = Decimal::new(5, 1);
            state.handle(&close, &emitter).unwrap();
            state.handle(&close, &emitter).unwrap();
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Report(ExecutionReport::Order(r)) if r.venue_order_id.as_str() == venue
            ));
        }
        assert!(rx.try_recv().is_err());
        assert_eq!(
            state.deferred_external_closes.len(),
            MAX_DEFERRED_EXTERNAL_CLOSES
        );
        assert!(
            !state
                .deferred_external_closes
                .contains_key(&"external-0".into())
        );
        assert!(
            state
                .deferred_external_closes
                .contains_key(&"external-1".into())
        );
        state.restore(std::iter::empty());
        assert!(state.deferred_external_closes.is_empty());
    }

    #[rstest]
    fn external_close_waits_for_queued_fills_before_querying_the_remainder() {
        use nautilus_model::{
            instruments::stubs::equity_aapl, orders::stubs::OrderFilledTestBuilder,
        };

        let (mut state, emitter, mut rx) = execution_rig();
        let venue = VenueOrderId::from("manual");
        let client = ClientOrderId::from("manual-client");
        let mut close = update("expired", "expired", venue.as_str(), client.as_str());
        close.order.filled_qty = Decimal::new(5, 1);
        state.handle(&close, &emitter).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::Order(_))
        ));
        let mut partial = update(
            "partial_fill",
            "partially_filled",
            venue.as_str(),
            client.as_str(),
        );
        partial.qty = Some(Decimal::new(25, 2));
        partial.order.filled_qty = partial.qty.unwrap();
        state.handle(&partial, &emitter).unwrap();
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) =
            rx.try_recv().unwrap()
        else {
            panic!("Expected a queued external execution");
        };
        state.bind_venue_id(venue, client);
        assert!(state.take_registered_closes().is_empty());

        let mut instrument = equity_aapl();
        instrument.id = "SPY.ALPACA".into();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id(client)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("500.00"))
            .build();
        let accepted = TestOrderEventStubs::accepted(&order, emitter.account_id(), venue);
        order.apply(accepted.clone()).unwrap();
        state.observe_reconciled_order(&order, &accepted);
        assert!(state.take_registered_closes().is_empty());
        let fill = OrderFilledTestBuilder::new(&order, &instrument.into())
            .trade_id(fills[0].trade_id)
            .last_px(fills[0].last_px)
            .last_qty(fills[0].last_qty)
            .build();
        order.apply(fill.clone()).unwrap();
        state.observe_reconciled_order(&order, &fill);
        let mut ready = state.take_registered_closes();
        assert_eq!(ready.len(), 1);
        let mut pending = super::super::reconnect_fills::PendingFills::default();
        assert_eq!(
            pending
                .open_gap(&mut state, &emitter, ready.pop().unwrap())
                .unwrap(),
            Some(venue)
        );
        partial.order.filled_qty = close.order.filled_qty;
        pending
            .handle_stream(&mut state, &emitter, &partial)
            .unwrap();
        assert!(pending.is_empty());
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills))
                if r.order_status == OrderStatus::Expired && fills.len() == 1
                    && fills[0].last_qty == Quantity::from("0.25")
        ));
    }

    #[test]
    fn incomplete_external_notional_recovery_does_not_block_a_tracked_order() {
        let (mut state, emitter, mut rx) = execution_rig();
        let mut pending = super::super::reconnect_fills::PendingFills::default();
        let mut trade = update("fill", "filled", "external", "manual");
        trade.order.qty = None;
        trade.order.notional = Some(Decimal::from(500));
        trade.qty = Some(Decimal::new(5, 1));
        pending.handle_stream(&mut state, &emitter, &trade).unwrap();
        assert!(!pending.is_empty());
        pending.discard_unresolved_notionals();
        assert!(pending.is_empty());
        assert!(rx.try_recv().is_err());
        pending
            .handle_stream(
                &mut state,
                &emitter,
                &update("new", "new", "local", "client-id"),
            )
            .unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
    }

    #[rstest]
    #[case::single(false)]
    #[case::multiple(true)]
    fn notional_stream_delivers_only_complete_executions(#[case] multiple: bool) {
        use super::super::reconnect_fills::{PendingFills, RecoveryStep};

        let (mut state, emitter, mut rx) = execution_rig();
        let mut pending = PendingFills::default();
        let venue = VenueOrderId::from("external");
        let mut trade = update("new", "new", "external", "manual");
        trade.order.qty = None;
        trade.order.notional = Some(Decimal::from(100));
        pending.handle_stream(&mut state, &emitter, &trade).unwrap();
        assert!(rx.try_recv().is_err());

        let mut partial = trade.clone();
        partial.event = "partial_fill".to_string();
        partial.order.status = "partially_filled".to_string();
        partial.order.filled_qty = Decimal::new(12, 2);
        partial.qty = Some(partial.order.filled_qty);
        if multiple {
            pending
                .handle_stream(&mut state, &emitter, &partial)
                .unwrap();
            assert!(rx.try_recv().is_err());
        }
        trade.event = "fill".to_string();
        trade.order.status = "filled".to_string();
        trade.order.filled_qty = Decimal::new(2, 1);
        trade.qty = Some(if multiple {
            Decimal::new(8, 2)
        } else {
            trade.order.filled_qty
        });
        let gap = pending.handle_stream(&mut state, &emitter, &trade).unwrap();
        assert_eq!(gap, multiple.then_some(venue));
        if multiple {
            // A lagging REST read and a stale stream update must not release a bare fill.
            let first = partial.fill(&emitter, None, 1.into()).unwrap();
            let last = trade.fill(&emitter, None, 2.into()).unwrap();
            pending
                .apply_step(
                    venue,
                    RecoveryStep::Fills(vec![first.clone()]),
                    &mut state,
                    &emitter,
                )
                .unwrap();
            pending
                .handle_stream(&mut state, &emitter, &partial)
                .unwrap();
            assert!(!pending.is_empty());
            assert!(rx.try_recv().is_err());
            pending
                .apply_step(
                    venue,
                    RecoveryStep::Fills(vec![last, first.clone(), first]),
                    &mut state,
                    &emitter,
                )
                .unwrap();
        }
        assert!(pending.is_empty());
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
            rx.try_recv().unwrap()
        else {
            panic!("Expected the completed notional order with its executions");
        };
        assert_eq!(report.quantity, Quantity::from("0.2"));
        assert_eq!(report.order_status, OrderStatus::Filled);
        assert_eq!(fills.len(), if multiple { 2 } else { 1 });
        if multiple {
            assert_eq!(fills[0].last_qty, Quantity::from("0.12"));
        }
        assert_eq!(
            fills
                .iter()
                .map(|fill| fill.last_qty.as_decimal())
                .sum::<Decimal>(),
            trade.order.filled_qty
        );
        assert!(
            fills
                .iter()
                .all(|f| f.client_order_id == report.client_order_id && f.venue_order_id == venue)
        );
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case("499.99875")]
    #[case("499.999999")]
    fn stream_and_activity_preserve_the_same_improved_fill(#[case] price: &str) {
        let (_, emitter, _rx) = execution_rig();
        let mut trade = update("fill", "filled", "venue-a", "original");
        trade.price = Some(Decimal::from_str_exact(price).unwrap());
        let ts = trade.ts_event().unwrap();
        let live = trade.fill(&emitter, None, ts).unwrap();
        let activity: FillActivity = serde_json::from_value(serde_json::json!({
            "id": "FILL-1", "order_id": "venue-a", "symbol": "SPY", "side": "buy",
            "qty": "1", "cum_qty": "1", "price": price, "transaction_time": "2026-11-18T15:30:00Z"
        }))
        .unwrap();
        let rest = activity.to_report(emitter.account_id(), None, ts).unwrap();
        assert_eq!(live.last_px.to_string(), price);
        assert_eq!(rest.last_px.to_string(), price);
        assert_eq!(live.trade_id, rest.trade_id);
    }

    #[rstest]
    #[case::empty("")]
    #[case::blank("   ")]
    #[case::non_ascii("ordre-é")]
    #[case::different("broker-alias")]
    fn stream_reports_keep_bound_identity(#[case] echo: &str) {
        let (mut state, emitter, mut rx) = execution_rig();
        let local = ClientOrderId::from("recovered");
        let venue = VenueOrderId::from("venue-a");
        state.bind_venue_id(venue, local);
        let fill = update("fill", "filled", venue.as_str(), echo);
        state.handle(&fill, &emitter).unwrap();

        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
            rx.try_recv().unwrap()
        else {
            panic!("Expected an order report with its fill");
        };
        assert_eq!(report.client_order_id, Some(local));
        assert_eq!(report.venue_order_id, venue);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].client_order_id, Some(local));
        assert_eq!(fills[0].venue_order_id, venue);
    }

    #[test]
    fn unbound_report_rejects_invalid_client_id() {
        let (state, emitter, _) = execution_rig();
        let row = update("new", "new", "unknown", "   ").order;
        assert!(
            state
                .order_report(&row, emitter.account_id(), None, 0.into())
                .is_err()
        );
    }

    #[rstest]
    #[case("SPY", "us_equity")]
    #[case("SPY261120C00745000", "us_option")]
    fn emits_acceptance_before_early_fill_and_deduplicates_replay(
        #[case] symbol: &str,
        #[case] asset_class: &str,
    ) {
        let (mut state, emitter, mut rx) = execution_rig_for(symbol);
        let update = |event, status| {
            let mut item = update(event, status, "venue-a", "client-id");
            item.order.symbol = symbol.to_string();
            item.order.asset_class = asset_class.to_string();
            item
        };
        assert_eq!(
            state.active_orders(),
            vec![(ClientOrderId::from("client-id"), None)]
        );
        state.handle(&update("fill", "filled"), &emitter).unwrap();
        state.handle(&update("new", "new"), &emitter).unwrap();
        state.handle(&update("fill", "filled"), &emitter).unwrap();
        assert!(state.active_orders().is_empty());
        assert!(state.tracked.is_empty());

        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Accepted(event))
            if event.venue_order_id == VenueOrderId::from("venue-a"))
        );
        let ExecutionEvent::Order(OrderEventAny::Filled(fill)) = rx.try_recv().unwrap() else {
            panic!("expected the canonical fill event");
        };

        let activity: FillActivity = serde_json::from_value(serde_json::json!({
            "id": "example-activity-id",
            "order_id": "venue-a",
            "symbol": symbol,
            "side": "buy",
            "qty": "1",
            "cum_qty": "1.000",
            "price": "500.00",
            "transaction_time": "2026-11-18T15:30:00Z"
        }))
        .unwrap();
        let report = activity
            .to_report(emitter.account_id(), None, UnixNanos::default())
            .unwrap();
        assert_eq!(fill.trade_id, report.trade_id);
        assert_eq!(fill.instrument_id, report.instrument_id);
        assert_eq!(fill.last_qty, report.last_qty);
        assert_eq!(fill.last_px, report.last_px);
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case::stock("SPY", "us_equity")]
    #[case::option("SPY261120C00745000", "us_option")]
    fn pending_snapshot_preserves_first_acceptance(
        #[case] symbol: &str,
        #[case] asset_class: &str,
        #[values(false, true)] snapshot_first: bool,
    ) {
        let (mut state, emitter, mut rx) = execution_rig_for(symbol);
        let message = |event, status| {
            let mut msg = update(event, status, "venue-a", "client-id");
            msg.order.symbol = symbol.into();
            msg.order.asset_class = asset_class.into();
            msg
        };
        let accepted = message("new", "new");
        if snapshot_first {
            let report = state
                .order_report(&accepted.order, emitter.account_id(), None, 0.into())
                .unwrap()
                .unwrap();
            state.apply_snapshot(&accepted.order, &report).unwrap();
            state.remember_report_acceptance(&report);
        } else {
            state.handle(&accepted, &emitter).unwrap();
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Order(OrderEventAny::Accepted(_))
            ));
        }
        let pending = message("pending_new", "pending_new");
        let report = pending
            .order
            .to_report(
                emitter.account_id(),
                Some(pending.order.client_id().unwrap()),
                0.into(),
            )
            .unwrap();
        state.apply_snapshot(&pending.order, &report).unwrap();
        let fill = message("fill", "filled");
        state.handle(&fill, &emitter).unwrap();
        state.handle(&fill, &emitter).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Filled(_))
        ));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn cache_restores_acceptance_for_new_and_existing_tracking(
        #[values(false, true)] existing: bool,
    ) {
        let (mut state, emitter, mut rx) = execution_rig();
        let id = ClientOrderId::from("client-id");
        let venue = VenueOrderId::from("venue-a");
        let mut order = state.tracked[&id].order.clone();
        let stale = order.clone();
        order
            .apply(TestOrderEventStubs::submitted(&order, emitter.account_id()))
            .unwrap();
        order
            .apply(TestOrderEventStubs::accepted(
                &order,
                emitter.account_id(),
                venue,
            ))
            .unwrap();
        if !existing {
            state = OrderState::default();
        }
        state.restore([&order].into_iter());
        state.register(&stale);
        let pending = update("pending_new", "pending_new", "venue-a", "client-id");
        let mut report = pending
            .order
            .to_report(emitter.account_id(), Some(id), 0.into())
            .unwrap();
        report.ts_last = order.ts_last();
        state.apply_snapshot(&pending.order, &report).unwrap();
        state
            .handle(&update("fill", "filled", "venue-a", "client-id"), &emitter)
            .unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Filled(_))
        ));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn incomplete_or_conflicting_group_evidence_does_not_bind_members() {
        let (mut state, emitter, _) = execution_rig();
        let list = OrderListId::from("GROUP");
        let root = ClientOrderId::from("ROOT");
        let child = ClientOrderId::from("STOP");
        let make = |kind, id, side| {
            let mut builder = OrderTestBuilder::new(kind);
            builder
                .instrument_id(instrument_id("SPY").unwrap())
                .client_order_id(id)
                .order_list_id(list)
                .side(side)
                .quantity(Quantity::from(1));
            builder
        };
        state.register(
            &make(OrderType::Limit, root, OrderSide::Buy)
                .price(Price::from("500"))
                .linked_order_ids(vec![child])
                .build(),
        );
        state.register(
            &make(OrderType::StopMarket, child, OrderSide::Sell)
                .trigger_price(Price::from("495"))
                .parent_order_id(root)
                .build(),
        );
        state.begin_group(list, root, "oto");
        let mut row = update("new", "new", "root-uuid", root.as_str()).order;
        row.order_class = Some("oto".into());
        assert!(state.bind_group(root, &row).is_err());
        assert_eq!(state.venue_for(root), None);
        assert_eq!(state.pending_group_root(child), Some(root));

        let mut stop = update("held", "held", "stop-uuid", "client-id").order;
        stop.order_type = "stop".into();
        stop.side = "sell".into();
        row.legs = Some(vec![stop.clone()]);
        assert!(state.bind_group(root, &row).is_err());
        assert_eq!(state.venue_for(root), None);
        assert_eq!(state.venue_for(child), None);
        assert_eq!(state.pending_group_root(child), Some(root));

        stop.client_order_id = "broker-stop".into();
        row.legs = Some(vec![stop]);
        state.bind_group(root, &row).unwrap();
        assert_eq!(state.venue_for(root), Some("root-uuid".into()));
        assert_eq!(state.venue_for(child), Some("stop-uuid".into()));
        assert_eq!(state.pending_group_root(child), None);

        let mut fill = update("fill", "filled", "root-uuid", root.as_str());
        fill.order.order_class = Some("oto".into());
        state.handle(&fill, &emitter).unwrap();
        assert_eq!(state.tracked[&root].status, OrderStatus::Filled);
        assert!(!state.terminal.contains_key(&root));
    }

    fn cached_oco_orders() -> (OrderAny, OrderAny) {
        let account = AccountId::from("ALPACA-001");
        let list = OrderListId::from("OCO");
        let profit_id = ClientOrderId::from("PROFIT");
        let stop_id = ClientOrderId::from("STOP");
        let make = |kind, id, sibling| {
            let mut builder = OrderTestBuilder::new(kind);
            builder
                .instrument_id(instrument_id("SPY").unwrap())
                .client_order_id(id)
                .side(OrderSide::Sell)
                .quantity(Quantity::from(1))
                .order_list_id(list)
                .linked_order_ids(vec![sibling])
                .contingency_type(ContingencyType::Oco);
            builder
        };
        let mut profit = make(OrderType::Limit, profit_id, stop_id)
            .price(Price::from("510"))
            .build();
        let mut stop = make(OrderType::StopMarket, stop_id, profit_id)
            .trigger_price(Price::from("495"))
            .build();
        let prior = VenueOrderId::from("original-profit");
        profit
            .apply(TestOrderEventStubs::submitted(&profit, account))
            .unwrap();
        profit
            .apply(TestOrderEventStubs::accepted(&profit, account, prior))
            .unwrap();
        stop.apply(TestOrderEventStubs::submitted(&stop, account))
            .unwrap();

        (profit, stop)
    }

    #[rstest]
    fn startup_leaves_excluded_group_closes_for_the_private_stream() {
        let (mut state, emitter, mut events) = execution_rig();
        let (profit, stop) = cached_oco_orders();
        state.restore([&profit, &stop].into_iter());
        let mut close = update("canceled", "canceled", "venue-stop", "broker-stop");
        close.order.order_class = Some("oco".into());
        close.order.order_type = "stop".into();
        close.order.side = "sell".into();
        close.order.filled_qty = Decimal::ONE;
        state.handle(&close, &emitter).unwrap();
        state.bind_venue_id("venue-stop".into(), stop.client_order_id());

        let scope = StartupScope::new(&["AAPL.ALPACA".into()]);
        state.replay_group_updates_in(&emitter, &scope);
        assert!(events.try_recv().is_err());
        assert!(state.take_fill_gaps(&scope).is_empty());
        let pending = state.take_fill_gaps(&StartupScope::All);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, "venue-stop");
    }

    #[rstest]
    fn restores_unbound_oco_exit_through_a_replaced_take_profit() {
        let (profit, stop) = cached_oco_orders();
        let profit_id = profit.client_order_id();
        let stop_id = stop.client_order_id();
        let prior = profit.venue_order_id().unwrap();

        let mut state = OrderState::default();
        state.restore(std::iter::once(&stop));
        assert!(!state.has_pending_groups());
        state.restore([&stop, &profit].into_iter());
        assert_eq!(state.pending_group_roots(None), [(profit_id, Some(prior))]);

        let mut row = update("new", "new", "new-profit", "replace-alias").order;
        row.order_class = Some("oco".into());
        row.side = "sell".into();
        let mut child = update("held", "held", "venue-stop", "broker-stop").order;
        child.order_type = "stop".into();
        child.side = "sell".into();
        row.legs = Some(vec![child]);
        assert!(state.bind_group(profit_id, &row).is_err());
        row.replaces = Some(prior.to_string());
        row.status = "pending_new".into();
        assert!(state.bind_group(profit_id, &row).is_err());
        assert_eq!(state.venue_for(profit_id), Some(prior));
        assert!(!state.is_superseded(prior));
        row.status = "new".into();
        state.bind_group(profit_id, &row).unwrap();
        assert_eq!(state.venue_for(profit_id), Some("new-profit".into()));
        assert_eq!(state.venue_for(stop_id), Some("venue-stop".into()));

        state.restore([&stop, &profit].into_iter());
        assert!(!state.has_pending_groups());
    }

    #[rstest]
    fn restores_closed_group_child_identity_without_rebinding() {
        let (profit, mut stop) = cached_oco_orders();
        let account = AccountId::from("ALPACA-001");
        let venue = VenueOrderId::from("venue-stop");
        let local = stop.client_order_id();
        stop.apply(TestOrderEventStubs::accepted(&stop, account, venue))
            .unwrap();
        stop.apply(TestOrderEventStubs::canceled(&stop, account, Some(venue)))
            .unwrap();

        let (mut state, emitter, mut events) = execution_rig();
        state.restore([&profit, &stop].into_iter());
        assert!(!state.has_pending_groups());
        assert!(!state.tracked.contains_key(&local));
        assert_eq!(state.venue_for(local), Some(venue));
        assert_eq!(state.client_for(venue), Some(local));

        for _ in 0..2 {
            let mut fill = update("fill", "filled", venue.as_str(), "broker-stop");
            fill.order.order_class = Some("oco".into());
            fill.order.order_type = "stop".into();
            fill.order.side = "sell".into();
            state.handle(&fill, &emitter).unwrap();
        }
        assert!(
            matches!(events.try_recv().unwrap(), ExecutionEvent::Report(ExecutionReport::Fill(fill))
                if fill.client_order_id == Some(local) && fill.venue_order_id == venue)
        );
        assert!(events.try_recv().is_err());
    }

    #[rstest]
    #[case::rest_first(true)]
    #[case::stream_first(false)]
    fn rejects_once_and_preserves_late_fill_identity(#[case] rest_first: bool) {
        let (mut state, emitter, mut rx) = execution_rig();
        let id = ClientOrderId::from("client-id");
        let rest = |state: &mut OrderState| {
            state.submit_failed(
                [id],
                CommandFailure::venue_rejected("invalid price"),
                &emitter,
            );
        };
        if rest_first {
            rest(&mut state);
            assert!(state.active_orders().is_empty());
        }
        state
            .handle(
                &update("rejected", "rejected", "venue-a", "client-id"),
                &emitter,
            )
            .unwrap();
        rest(&mut state);
        assert!(state.active_orders().is_empty());
        assert!(!state.tracked.contains_key(&id));
        assert!(state.terminal.contains_key(&id));
        let ExecutionEvent::Order(OrderEventAny::Rejected(event)) = rx.try_recv().unwrap() else {
            panic!("Expected one rejection");
        };
        assert_eq!(event.client_order_id, id);
        assert_eq!(
            event.reason.as_str(),
            if rest_first {
                "invalid price"
            } else {
                "Alpaca trade stream rejected the order"
            }
        );

        for _ in 0..2 {
            state
                .handle(
                    &update("fill", "filled", "venue-a", "broker-alias"),
                    &emitter,
                )
                .unwrap();
        }
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Report(ExecutionReport::Fill(fill))
            if fill.client_order_id == Some(id) && fill.venue_order_id == VenueOrderId::from("venue-a"))
        );
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn ambiguous_submit_retains_active_order_and_staged_instructions() {
        let (mut state, emitter, mut rx) = execution_rig();
        let id = ClientOrderId::from("client-id");
        let advanced = serde_json::json!({"algorithm": "VWAP"});
        state.stage_advanced_instructions(id.to_string(), advanced.clone());
        let timeout =
            nautilus_network::http::HttpClientError::TimeoutError("submit timed out".into());
        state.submit_failed([id], super::super::classify(&timeout.into()), &emitter);
        assert_eq!(state.active_orders(), vec![(id, None)]);
        assert!(rx.try_recv().is_err());

        state
            .handle(&update("new", "new", "venue-a", "client-id"), &emitter)
            .unwrap();
        assert_eq!(
            state.advanced_instructions("venue-a".into()),
            Some(&advanced)
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
    }

    #[rstest]
    fn not_sent_closes_each_submitted_group_member() {
        let (mut state, emitter, mut rx) = execution_rig();
        let parent = ClientOrderId::from("client-id");
        let child = ClientOrderId::from("child-id");
        state.register(
            &OrderTestBuilder::new(OrderType::Market)
                .instrument_id(instrument_id("SPY").unwrap())
                .client_order_id(child)
                .quantity(Quantity::from(1))
                .build(),
        );
        state.submit_failed(
            [parent, child],
            CommandFailure::not_sent("task closed"),
            &emitter,
        );
        for id in [parent, child] {
            assert!(
                matches!(rx.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Rejected(event))
                if event.client_order_id == id && event.reason == "task closed")
            );
        }
        assert!(state.active_orders().is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[case("canceled", OrderStatus::Canceled)]
    #[case("expired", OrderStatus::Expired)]
    fn terminal_snapshot_removes_order_from_active_index(
        #[case] status: &str,
        #[case] expected: OrderStatus,
    ) {
        let (mut state, emitter, _) = execution_rig();
        let row = update(status, status, "venue-a", "client-id").order;
        let report = row
            .to_report(
                emitter.account_id(),
                Some(row.client_id().unwrap()),
                UnixNanos::default(),
            )
            .unwrap();
        assert_eq!(report.order_status, expected);
        state.apply_snapshot(&row, &report).unwrap();
        assert!(state.active_orders().is_empty());
        assert!(state.tracked.is_empty());
        assert_eq!(
            state.client_for(row.venue_id().unwrap()),
            Some(row.client_id().unwrap())
        );
    }

    #[rstest]
    #[case::older("2026-11-18T15:30:00Z", Decimal::new(25, 2))]
    #[case::same_time_with_fewer_fills("2026-11-18T15:30:02Z", Decimal::ZERO)]
    fn reconnect_snapshot_preserves_partial_fill(
        #[case] snapshot_time: &str,
        #[case] snapshot_filled_qty: Decimal,
    ) {
        let (mut state, emitter, mut rx) = execution_rig();
        let id = ClientOrderId::from("client-id");
        let accepted = update("new", "new", "venue-a", id.as_str());
        let mut partial = update("partial_fill", "partially_filled", "venue-a", id.as_str());
        let quarter = Decimal::new(25, 2);
        partial.timestamp = Some("2026-11-18T15:30:02Z".into());
        partial.order.filled_qty = quarter + quarter;
        partial.qty = Some(quarter);
        state.handle(&accepted, &emitter).unwrap();
        state.handle(&partial, &emitter).unwrap();
        let partial_fill = partial
            .fill(&emitter, Some(id), partial.ts_event().unwrap())
            .unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Filled(fill)) if fill.trade_id == partial_fill.trade_id
        ));

        let mut old = accepted.order;
        old.updated_at = Some(snapshot_time.into());
        old.filled_qty = snapshot_filled_qty;

        // Recovery can carry a valid late fill alongside an older order status.
        let mut late = partial.clone();
        late.timestamp = Some("2026-11-18T15:30:01Z".into());
        late.order.filled_qty = quarter;
        let late_fill = late
            .fill(&emitter, Some(id), late.ts_event().unwrap())
            .unwrap();
        let mut pending = super::super::reconnect_fills::PendingFills::default();
        pending
            .apply(
                &mut state,
                &emitter,
                old.clone(),
                vec![partial_fill, late_fill.clone(), late_fill.clone()],
            )
            .unwrap();
        assert_eq!(state.tracked[&id].status, OrderStatus::PartiallyFilled);
        assert_eq!(state.tracked[&id].filled_qty, quarter + quarter);
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills))
                if fills.len() == 1 && fills[0].trade_id == late_fill.trade_id
        ));

        state.handle(&late, &emitter).unwrap();
        state.handle(&partial, &emitter).unwrap();
        assert!(rx.try_recv().is_err());

        old.status = "canceled".into();
        old.updated_at = Some("2026-11-18T15:30:03Z".into());
        old.filled_qty = quarter + quarter;
        pending.apply(&mut state, &emitter, old, vec![]).unwrap();
        assert!(state.active_orders().is_empty());
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills))
                if report.order_status == OrderStatus::Canceled && fills.is_empty()
        ));
    }

    #[rstest]
    fn terminal_snapshot_remembers_rest_fill_before_stream_replays() {
        let (mut state, emitter, mut rx) = execution_rig();
        let update = update("fill", "filled", "venue-a", "client-id");
        let id = update.order.client_id().unwrap();
        let ts = update.ts_event().unwrap();
        let report = update
            .order
            .to_report(emitter.account_id(), Some(id), ts)
            .unwrap();
        state.apply_snapshot(&update.order, &report).unwrap();
        assert!(state.tracked.is_empty());
        let fill = update.fill(&emitter, Some(id), ts).unwrap();
        state.remember_fill(&fill);
        state.handle(&update, &emitter).unwrap();
        assert_eq!(state.terminal[&id].fills, HashSet::from([fill.trade_id]));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn restores_terminal_replacement_history_from_cached_order() {
        let (mut state, emitter, mut rx) = execution_rig();
        let id = ClientOrderId::from("client-id");
        let initial = state.tracked[&id].order.clone();
        let mut closed = initial.clone();
        let mut apply_event = || {
            let ExecutionEvent::Order(event) = rx.try_recv().unwrap() else {
                panic!("Expected a native order event");
            };
            closed.apply(event).unwrap();
        };

        state
            .handle(&update("new", "new", "venue-a", id.as_str()), &emitter)
            .unwrap();
        apply_event();
        state.register_alias("replace-alias".into(), id);
        let mut replacement = update("new", "new", "venue-b", "replace-alias");
        replacement.order.replaces = Some("venue-a".into());
        state.handle(&replacement, &emitter).unwrap();
        apply_event();
        state
            .handle(
                &update("fill", "filled", "venue-b", "replace-alias"),
                &emitter,
            )
            .unwrap();
        apply_event();
        assert!(closed.is_closed());

        let mut restored = OrderState::default();
        restored.restore(std::iter::once(&closed));
        restored.register(&initial);
        assert!(restored.active_orders().is_empty());
        assert!(restored.tracked.is_empty());
        assert_eq!(restored.venue_for(id), Some("venue-b".into()));
        assert_eq!(restored.client_for("venue-a".into()), Some(id));
        assert_eq!(restored.client_for("venue-b".into()), Some(id));
        let old = update("new", "new", "venue-a", id.as_str());
        assert!(
            restored
                .order_report(&old.order, emitter.account_id(), None, 0.into())
                .unwrap()
                .is_none()
        );

        restored
            .handle(
                &update("fill", "filled", "venue-b", "replace-alias"),
                &emitter,
            )
            .unwrap();
        restored
            .handle(
                &update("canceled", "canceled", "venue-a", "obsolete-alias"),
                &emitter,
            )
            .unwrap();
        assert!(rx.try_recv().is_err());

        for _ in 0..2 {
            restored
                .handle(
                    &update("fill", "filled", "venue-a", "obsolete-alias"),
                    &emitter,
                )
                .unwrap();
        }
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::Fill(fill))
            if fill.client_order_id == Some(id) && fill.venue_order_id == VenueOrderId::from("venue-a")
        ));
        assert!(rx.try_recv().is_err());
        assert_eq!(restored.venue_for(id), Some("venue-b".into()));
    }

    #[test]
    fn late_predecessor_fill_releases_the_successor_terminal_once() {
        let (mut state, emitter, mut rx) = execution_rig();
        let mut pending = super::super::reconnect_fills::PendingFills::default();
        let local = ClientOrderId::from("client-id");
        state
            .handle(&update("new", "new", "old", "client-id"), &emitter)
            .unwrap();
        state.register_alias("replacement".to_owned(), local);
        let mut canceled = update("canceled", "canceled", "new", "replacement");
        canceled.order.replaces = Some("old".to_string());
        canceled.order.filled_qty = Decimal::new(5, 1);
        assert_eq!(
            pending
                .handle_stream(&mut state, &emitter, &canceled)
                .unwrap(),
            Some("new".into())
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Updated(_))
        ));
        assert!(rx.try_recv().is_err());

        let mut late = update("partial_fill", "partially_filled", "old", "client-id");
        late.qty = Some(canceled.order.filled_qty);
        late.order.filled_qty = canceled.order.filled_qty;
        pending.handle_stream(&mut state, &emitter, &late).unwrap();
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
            rx.try_recv().unwrap()
        else {
            panic!("Expected the real predecessor execution with the successor cancellation");
        };
        assert_eq!(report.order_status, OrderStatus::Canceled);
        assert_eq!(report.venue_order_id.as_str(), "new");
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].client_order_id, Some(local));
        assert_eq!(fills[0].venue_order_id.as_str(), "old");
        assert_eq!(fills[0].last_qty, Quantity::from("0.5"));
        assert!(pending.is_empty());
        pending.handle_stream(&mut state, &emitter, &late).unwrap();
        pending
            .handle_stream(&mut state, &emitter, &canceled)
            .unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn advanced_replacement_keeps_metadata_scoped_to_broker_order_id() {
        let (mut state, emitter, _) = execution_rig();
        let client_id = ClientOrderId::from("client-id");
        let initial = serde_json::json!({"algorithm": "VWAP", "max_percentage": "0.1"});
        let changed = serde_json::json!({"algorithm": "VWAP", "max_percentage": "0.2"});
        state.stage_advanced_instructions(client_id.to_string(), initial.clone());
        state
            .handle(&update("new", "new", "venue-a", "client-id"), &emitter)
            .unwrap();

        state.register_alias("replace-alias".to_string(), client_id);
        state.stage_advanced_instructions("replace-alias".to_string(), changed.clone());
        let mut replacement = update("new", "new", "venue-b", "replace-alias");
        replacement.order.replaces = Some("venue-a".to_string());
        state.handle(&replacement, &emitter).unwrap();

        let mut stale = update("new", "new", "venue-a", "client-id");
        stale.order.advanced_instructions = Some(initial.clone());
        state.handle(&stale, &emitter).unwrap();
        assert_eq!(
            state.advanced_instructions("venue-a".into()),
            Some(&initial)
        );
        assert_eq!(
            state.advanced_instructions("venue-b".into()),
            Some(&changed)
        );

        let mut ordinary_replace = update("new", "new", "venue-c", "other-alias");
        ordinary_replace.order.replaces = Some("venue-b".to_string());
        state.handle(&ordinary_replace, &emitter).unwrap();
        assert_eq!(
            state.advanced_instructions("venue-c".into()),
            Some(&changed)
        );
    }

    #[rstest]
    fn snapshot_recovers_instructions_for_an_untracked_order() {
        let mut state = OrderState::default();
        let mut order = update("new", "new", "venue-a", "external-id").order;
        let instructions = serde_json::json!({"algorithm": "DMA", "destination": "ARCA"});
        order.advanced_instructions = Some(instructions.clone());
        let report = order
            .to_report(
                AccountId::from("ALPACA-001"),
                Some(ClientOrderId::from("external-id")),
                UnixNanos::default(),
            )
            .unwrap();

        state.apply_snapshot(&order, &report).unwrap();
        order.advanced_instructions = None;
        state.apply_snapshot(&order, &report).unwrap();
        assert_eq!(
            state.advanced_instructions("venue-a".into()),
            Some(&instructions)
        );
    }

    #[rstest]
    #[case("AAPL261218C00200000")]
    #[case("SPXW261218C06000000")]
    fn option_fill_wins_over_an_unconfirmed_replacement(#[case] symbol: &str) {
        let (mut state, emitter, mut rx) = execution_rig_for(symbol);
        let client_id = ClientOrderId::from("client-id");
        let row = |event, status, venue, client| {
            let mut item = update(event, status, venue, client);
            item.order.symbol = symbol.into();
            item.order.asset_class = "us_option".into();
            item
        };
        state
            .handle(&row("new", "new", "old", "client-id"), &emitter)
            .unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
        let mut successor = row("accepted", "accepted", "next", "alias");
        successor.order.replaces = Some("old".into());
        state
            .confirm_replacement(&successor.order, &emitter, None)
            .unwrap();
        assert!(
            state
                .order_report(&successor.order, emitter.account_id(), None, 0.into())
                .unwrap()
                .is_none()
        );
        state.handle(&successor, &emitter).unwrap();
        state
            .handle(&row("fill", "filled", "old", "client-id"), &emitter)
            .unwrap();
        state
            .handle(&row("fill", "filled", "old", "client-id"), &emitter)
            .unwrap();
        let mut rejected = row("order_replace_rejected", "rejected", "next", "alias");
        rejected.order.replaces = Some("old".into());
        state.handle(&rejected, &emitter).unwrap();
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Filled(fill))
            if fill.client_order_id == client_id && fill.venue_order_id.as_str() == "old")
        );
        assert_eq!(state.venue_for(client_id), Some("old".into()));
        assert!(state.active_orders().is_empty());
        assert!(state.working_order(client_id, "old".into()).is_none());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn snapshot_can_discover_a_successor_across_a_missed_replacement() {
        let (mut state, emitter, _rx) = execution_rig();
        let client = ClientOrderId::from("client-id");
        let a = update("new", "new", "a", client.as_str());
        state.handle(&a, &emitter).unwrap();
        let mut c = update("new", "new", "c", "last-replace").order;
        c.replaces = Some("b".into());
        state.register_alias(c.client_order_id.clone(), client);
        let report = state
            .order_report(&c, emitter.account_id(), None, 0.into())
            .unwrap()
            .unwrap();
        state.apply_snapshot(&c, &report).unwrap();
        assert_eq!(state.venue_for(client), Some("c".into()));
        for previous in ["a", "b"] {
            assert!(state.is_superseded(previous.into()));
            assert_eq!(state.client_for(previous.into()), Some(client));
        }
    }

    #[rstest]
    fn confirmed_rest_replacements_rebind_successive_updates_once() {
        let (mut state, emitter, mut rx) = execution_rig();
        let client_id = ClientOrderId::from("client-id");
        state
            .handle(&update("new", "new", "venue-a", "client-id"), &emitter)
            .unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));

        let mut quantity = update("new", "pending_new", "venue-b", "quantity-id");
        quantity.order.replaces = Some("venue-a".to_owned());
        quantity.order.qty = Some(Decimal::from(2));
        state
            .confirm_replacement(&quantity.order, &emitter, None)
            .unwrap();
        assert_eq!(state.venue_for(client_id), Some("venue-a".into()));
        assert!(rx.try_recv().is_err());

        quantity.order.status = "new".to_owned();
        state
            .confirm_replacement(&quantity.order, &emitter, None)
            .unwrap();
        assert_eq!(state.venue_for(client_id), Some("venue-b".into()));
        assert_eq!(
            state.active_orders(),
            vec![(client_id, Some("venue-b".into()))]
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Updated(event))
            if event.venue_order_id == Some("venue-b".into()) && event.quantity == Quantity::from(2)
        ));
        state.handle(&quantity, &emitter).unwrap();

        let mut price = update("new", "new", "venue-c", "price-id");
        price.order.replaces = Some("venue-b".to_owned());
        price.order.qty = Some(Decimal::from(2));
        price.order.limit_price = Some(Decimal::from(495));
        state
            .confirm_replacement(&price.order, &emitter, None)
            .unwrap();
        assert_eq!(state.venue_for(client_id), Some("venue-c".into()));
        assert_eq!(
            state.active_orders(),
            vec![(client_id, Some("venue-c".into()))]
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Updated(event))
            if event.venue_order_id == Some("venue-c".into())
                && event.quantity == Quantity::from(2)
                && event.price == Some(Price::from("495"))
        ));
        state.handle(&price, &emitter).unwrap();
        // Both prior legs can still lack replaced_by in an earlier REST read.
        let original = update("new", "new", "venue-a", "client-id").order;
        for stale in [&original, &quantity.order] {
            assert!(
                state
                    .order_report(stale, emitter.account_id(), None, 0.into())
                    .unwrap()
                    .is_none()
            );
        }
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn replacement_rebinds_the_logical_order_and_ignores_old_cancellation() {
        let (mut state, emitter, mut rx) = execution_rig();
        let client_id = ClientOrderId::from("client-id");
        state
            .handle(&update("new", "new", "venue-a", "client-id"), &emitter)
            .unwrap();
        state.register_alias("replace-alias".to_string(), client_id);

        let mut replacement = update("new", "new", "venue-b", "replace-alias");
        replacement.order.replaces = Some("venue-a".to_string());
        state.handle(&replacement, &emitter).unwrap();
        state
            .handle(
                &update("canceled", "canceled", "venue-a", "client-id"),
                &emitter,
            )
            .unwrap();
        state
            .handle(
                &update("canceled", "canceled", "venue-b", "replace-alias"),
                &emitter,
            )
            .unwrap();

        assert_eq!(
            state.venue_for(client_id),
            Some(VenueOrderId::from("venue-b"))
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Updated(event))
            if event.venue_order_id == Some(VenueOrderId::from("venue-b")) && event.client_order_id == client_id)
        );
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Canceled(event))
            if event.venue_order_id == Some(VenueOrderId::from("venue-b")) && event.client_order_id == client_id)
        );
        assert!(rx.try_recv().is_err());
    }
}
