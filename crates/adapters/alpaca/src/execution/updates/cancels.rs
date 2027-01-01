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

use std::collections::{HashMap, hash_map::Entry};

use anyhow::ensure;
use nautilus_common::messages::execution::CancelOrder;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    enums::OrderStatus,
    identifiers::{ClientOrderId, VenueOrderId},
    orders::{Order, OrderAny},
    types::Quantity,
};
use tokio::sync::oneshot;

use super::{BrokerOrder, OrderState, awaits_acceptance};

type CancelTarget = Result<Option<VenueOrderId>, &'static str>;

pub(in crate::execution) enum CancelRoute {
    Send(VenueOrderId),
    Wait(oneshot::Receiver<CancelTarget>),
    Done,
}

struct PendingCancel {
    order: OrderAny,
    command_id: UUID4,
    target: Option<oneshot::Sender<CancelTarget>>,
}

#[derive(Debug)]
struct PendingReplacement {
    predecessor: VenueOrderId,
    alias: String,
    command_id: UUID4,
    quantity: Option<Quantity>,
}

#[derive(Debug, Default)]
pub(super) struct CancelState {
    submitting: HashMap<ClientOrderId, Option<VenueOrderId>>,
    replacing: HashMap<ClientOrderId, PendingReplacement>,
    waiting: HashMap<ClientOrderId, PendingCancel>,
}

impl CancelState {
    pub(super) fn has_pending_upsize(&self, id: ClientOrderId, row: &BrokerOrder) -> bool {
        self.replacing
            .get(&id)
            .filter(|pending| pending.predecessor.as_str() == row.id)
            .and_then(|pending| pending.quantity)
            .is_some_and(|qty| qty.as_decimal() > row.filled_qty)
    }

    pub(super) fn replacement_command_id(
        &self,
        id: ClientOrderId,
        row: &BrokerOrder,
    ) -> Option<UUID4> {
        self.replacing
            .get(&id)
            .filter(|pending| row.matches_replacement(pending.predecessor, &pending.alias))
            .map(|pending| pending.command_id)
    }
}

impl std::fmt::Debug for PendingCancel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingCancel")
            .field("command_id", &self.command_id)
            .finish_non_exhaustive()
    }
}

impl OrderState {
    pub(in crate::execution) fn sync_pending_cancel(&mut self, order: &OrderAny) {
        if let Some(tracked) = self.tracked.get_mut(&order.client_order_id()) {
            tracked.pending_cancel = order.has_pending_cancel_command();
        }
    }

    pub(in crate::execution) fn is_cancel_all_target(&self, order: &OrderAny) -> bool {
        let id = order.client_order_id();

        if order.has_pending_cancel_command() || self.cancels.waiting.contains_key(&id) {
            return false;
        }

        // Open orders can be imported directly into the cache. Earlier states need a local handoff.
        order.is_open()
            || (self.index.current.contains_key(&id)
                && order.emulation_trigger().is_none()
                && awaits_acceptance(order.status()))
    }

    pub(in crate::execution) fn plan_cancel(
        &mut self,
        order: &OrderAny,
        command: &CancelOrder,
    ) -> anyhow::Result<CancelRoute> {
        let id = order.client_order_id();
        if order.is_closed() || self.is_terminal(id) {
            return Ok(CancelRoute::Done);
        }
        if let Some(waiting) = self.cancels.waiting.get(&id) {
            ensure!(
                waiting.command_id == command.command_id,
                "Alpaca already has a cancel waiting for this order"
            );
            return Ok(CancelRoute::Done);
        }
        if !self.cancels.replacing.contains_key(&id) {
            match self
                .active_order_id(order, command.venue_order_id)
                .or_else(|error| self.submit_venue(id).ok_or(error))
            {
                Ok(venue) => {
                    self.register(order);
                    return Ok(CancelRoute::Send(venue));
                }
                Err(error) if !self.cancels.submitting.contains_key(&id) => return Err(error),
                Err(_) => {}
            }
        }
        self.sync_pending_cancel(order);
        let (sender, receiver) = oneshot::channel();
        self.cancels.waiting.insert(
            id,
            PendingCancel {
                order: order.clone(),
                command_id: command.command_id,
                target: Some(sender),
            },
        );
        Ok(CancelRoute::Wait(receiver))
    }

    pub(in crate::execution) fn take_cancel(
        &mut self,
        id: ClientOrderId,
        command_id: UUID4,
    ) -> bool {
        if let Entry::Occupied(entry) = self.cancels.waiting.entry(id)
            && entry.get().command_id == command_id
        {
            entry.remove();
            true
        } else {
            false
        }
    }

    pub(in crate::execution) fn validate_cancel_target(
        &self,
        id: ClientOrderId,
        venue: VenueOrderId,
    ) -> CancelTarget {
        if self.is_terminal(id) {
            return Ok(None);
        }
        if self.venue_for(id).or_else(|| self.submit_venue(id)) == Some(venue)
            && !self.cancels.replacing.contains_key(&id)
            && !self.external_replacements.contains_key(&venue)
        {
            Ok(Some(venue))
        } else {
            Err("Alpaca cancel target changed before transmission")
        }
    }

    pub(in crate::execution) fn stop_waiting_cancels(&mut self, emitter: &ExecutionEventEmitter) {
        for (_, waiting) in self.cancels.waiting.drain() {
            emitter.emit_order_cancel_denied(
                &waiting.order,
                "Alpaca execution session ended before sending the cancel",
                super::super::now(),
                Some(waiting.command_id),
            );
        }
        self.cancels.submitting.clear();
    }

    pub(in crate::execution) fn begin_submit(&mut self, id: ClientOrderId) {
        self.cancels.submitting.insert(id, None);
    }

    pub(in crate::execution) fn finish_submit(&mut self, id: ClientOrderId) {
        if self.cancels.submitting.get(&id) == Some(&None) {
            self.cancels.submitting.remove(&id);
            self.resolve_cancel(id, Err("Alpaca submission did not confirm a cancel target"));
        }
    }

    pub(super) fn submit_venue(&self, id: ClientOrderId) -> Option<VenueOrderId> {
        self.cancels.submitting.get(&id).copied().flatten()
    }

    pub(in crate::execution) fn begin_replacement(
        &mut self,
        id: ClientOrderId,
        predecessor: VenueOrderId,
        alias: &str,
        command_id: UUID4,
        quantity: Option<Quantity>,
    ) -> anyhow::Result<()> {
        ensure!(
            !self.cancels.waiting.contains_key(&id),
            "Alpaca already has a cancel waiting for this order"
        );
        let Entry::Vacant(entry) = self.cancels.replacing.entry(id) else {
            anyhow::bail!("Alpaca order replacement is already unresolved");
        };
        entry.insert(PendingReplacement {
            predecessor,
            alias: alias.to_owned(),
            command_id,
            quantity,
        });
        Ok(())
    }

    fn replacement_refused(
        &mut self,
        id: ClientOrderId,
        alias: &str,
    ) -> Option<(&OrderAny, VenueOrderId, UUID4)> {
        let Entry::Occupied(entry) = self.cancels.replacing.entry(id) else {
            return None;
        };
        if entry.get().alias != alias {
            return None;
        }
        let pending = entry.remove();
        self.forget_replacement_request(alias);
        let target = self.validate_cancel_target(id, pending.predecessor);
        self.resolve_cancel(id, target);
        let order = self.working_order(id, pending.predecessor)?;
        Some((order, pending.predecessor, pending.command_id))
    }

    pub(in crate::execution) fn pending_replacement(
        &self,
        id: ClientOrderId,
    ) -> Option<(VenueOrderId, &str)> {
        self.cancels
            .replacing
            .get(&id)
            .map(|pending| (pending.predecessor, pending.alias.as_str()))
    }

    pub(in crate::execution) fn deny_replacement(
        &mut self,
        id: ClientOrderId,
        alias: &str,
        reason: &str,
        emitter: &ExecutionEventEmitter,
    ) {
        if let Some((order, venue, command_id)) = self.replacement_refused(id, alias) {
            emitter.emit_order_modify_denied_event(
                order.strategy_id(),
                order.instrument_id(),
                id,
                Some(venue),
                reason,
                super::super::now(),
                Some(command_id),
            );
        }
    }

    pub(in crate::execution) fn reject_replacement(
        &mut self,
        id: ClientOrderId,
        alias: &str,
        reason: &str,
        ts_event: UnixNanos,
        emitter: &ExecutionEventEmitter,
    ) {
        let Some((order, venue, command_id)) = self.replacement_refused(id, alias) else {
            log::debug!("Unmatched Alpaca replacement rejection for client order ID {alias}");
            return;
        };
        emitter.emit_order_modify_rejected(order, Some(venue), reason, ts_event, Some(command_id));
    }

    pub(in crate::execution) fn observe_submit_response(
        &mut self,
        id: ClientOrderId,
        row: &BrokerOrder,
    ) -> anyhow::Result<()> {
        self.resolve_order(row, Some(id))?;
        self.remember_advanced_instructions(row)?;
        if row.supported()
            && !self.is_terminal(id)
            && self.venue_for(id).is_none()
            && row.replaced_by.is_none()
            && matches!(
                row.status.as_str(),
                "accepted" | "pending_new" | "new" | "partially_filled"
            )
            && let Some(bound) = self.cancels.submitting.get_mut(&id)
        {
            let venue = row.venue_id()?;
            self.index.bind(venue, id);
            *bound = Some(venue);
        }
        self.observe_order_cancel(id, row)
    }

    pub(in crate::execution) fn observe_cancel(&mut self, row: &BrokerOrder) -> anyhow::Result<()> {
        if self.cancels.submitting.is_empty()
            && self.cancels.replacing.is_empty()
            && self.cancels.waiting.is_empty()
        {
            return Ok(());
        }
        if let Some(id) = self.broker_order_client_id(row)? {
            self.observe_order_cancel(id, row)?;
        }
        Ok(())
    }

    pub(super) fn observe_order_cancel(
        &mut self,
        id: ClientOrderId,
        row: &BrokerOrder,
    ) -> anyhow::Result<()> {
        if !self.cancels.submitting.contains_key(&id)
            && !self.cancels.replacing.contains_key(&id)
            && !self.cancels.waiting.contains_key(&id)
        {
            return Ok(());
        }
        if self.is_terminal(id) {
            self.resolve_terminal_cancel(id);
            return Ok(());
        }
        if row.replaced_by.is_some() || row.status == "replaced" || row.status == "pending_replace"
        {
            return Ok(());
        }

        let Ok(status) = super::super::orders::parse_order_status(&row.status) else {
            return Ok(());
        };
        let venue = row.venue_id()?;
        let current = self.venue_for(id);
        if let Some(pending) = self.cancels.replacing.get(&id) {
            let confirmed = row.confirmed_predecessor().is_some()
                && row.matches_replacement(pending.predecessor, &pending.alias)
                && current == Some(venue);
            let predecessor_closed = venue == pending.predecessor && status.is_closed();
            if !confirmed && !predecessor_closed {
                return Ok(());
            }
            self.cancels.replacing.remove(&id);
        } else if current.is_some_and(|current| current != venue) {
            return Ok(());
        }

        if status.is_closed() || status == OrderStatus::PendingCancel {
            self.cancels.submitting.remove(&id);
            self.resolve_cancel(id, Ok(None));
        } else if current == Some(venue) || self.submit_venue(id) == Some(venue) {
            // A POST receipt can route a cancel before the stream binds the order.
            // Keep this receipt separate from the active-order reconciliation index.
            if current.is_some() {
                self.cancels.submitting.remove(&id);
            }
            self.resolve_cancel(id, Ok(Some(venue)));
        }
        Ok(())
    }

    pub(super) fn resolve_terminal_cancel(&mut self, id: ClientOrderId) {
        self.cancels.submitting.remove(&id);
        self.cancels.replacing.remove(&id);
        self.resolve_cancel(id, Ok(None));
    }

    pub(in crate::execution) fn is_terminal(&self, id: ClientOrderId) -> bool {
        self.terminal.contains_key(&id)
            || self
                .tracked
                .get(&id)
                .is_some_and(|order| order.status.is_closed())
    }

    fn resolve_cancel(&mut self, id: ClientOrderId, target: CancelTarget) {
        if let Some(waiting) = self.cancels.waiting.get_mut(&id)
            && let Some(sender) = waiting.target.take()
        {
            let _ = sender.send(target);
        }
    }
}
