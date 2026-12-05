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

//! Order-scoped recovery when the broker's fills lag its order snapshot.

use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use futures_util::{StreamExt, stream};
use nautilus_common::messages::ExecutionReport;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;
use tokio::time::Instant;

use super::{
    StreamTask, lock_state, now, order_fills,
    reconciliation::MAX_ORDER_LOOKUPS,
    reports::BrokerOrder,
    retryable_recovery_error,
    updates::{OrderState, TradeUpdate},
};

const FILL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct PendingOrder {
    order: BrokerOrder,
    report: OrderStatusReport,
    accounted: Decimal,
}

#[derive(Debug, Default)]
pub(super) struct PendingFills {
    orders: BTreeMap<VenueOrderId, PendingOrder>,
    pub(super) deadline: Option<Instant>,
}

impl PendingFills {
    pub(super) fn start(&mut self) {
        self.deadline = Some(Instant::now() + FILL_RECOVERY_TIMEOUT);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    pub(super) fn incomplete(&self) -> anyhow::Error {
        match self.orders.values().next() {
            Some(pending) => anyhow::anyhow!(
                "Alpaca fill recovery incomplete for {} order(s), including {}: {} filled, {} accounted for",
                self.orders.len(),
                pending.report.venue_order_id,
                pending.report.filled_qty,
                pending.accounted,
            ),
            None => anyhow::anyhow!("Alpaca fill recovery incomplete"),
        }
    }

    pub(super) fn apply(
        &mut self,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        mut order: BrokerOrder,
        mut fills: Vec<FillReport>,
    ) -> anyhow::Result<()> {
        let venue = order.venue_id()?;
        let pending = self.orders.remove(&venue);
        let was_pending = pending.is_some();
        let Some(mut report) = state.order_report(&order, emitter.account_id(), None, now())?
        else {
            return publish_fills(state, emitter, fills);
        };
        if let Some(previous) = pending
            && (report.ts_last < previous.report.ts_last
                || report.filled_qty < previous.report.filled_qty
                || (previous.report.order_status.is_closed() && !report.order_status.is_closed()))
        {
            order = previous.order;
            report = previous.report;
        }

        for fill in &mut fills {
            fill.client_order_id = report.client_order_id;
        }
        if order.supports_fill_recovery()
            && let Some((known, seen)) = state.fill_evidence(&report)
        {
            let accounted = accounted_qty(&report, known, seen, &mut fills);
            if accounted < report.filled_qty.as_decimal() {
                publish_fills(state, emitter, fills)?;
                self.orders.insert(
                    venue,
                    PendingOrder {
                        order,
                        report,
                        accounted,
                    },
                );
                return Ok(());
            }
        } else if was_pending {
            // The order closed or changed binding while its fills were in flight.
            return publish_fills(state, emitter, fills);
        }
        state.confirm_replacement(&order, emitter, None)?;
        state.apply_snapshot(&order, &report)?;
        for fill in &fills {
            state.remember_fill(fill);
        }
        state.remember_report_acceptance(&report);
        emitter.try_send_execution_report(ExecutionReport::OrderWithFills(Box::new(report), fills))
    }

    pub(super) fn apply_update(
        &mut self,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        update: &TradeUpdate,
    ) -> anyhow::Result<bool> {
        if self.is_empty()
            || !update.carries_fill_evidence()
            || !self.orders.contains_key(&update.order.venue_id()?)
        {
            return Ok(false);
        }
        let fills = if update.is_fill() {
            vec![update.fill(emitter, None, update.ts_event()?)?]
        } else {
            Vec::new()
        };
        self.apply(state, emitter, update.order.clone(), fills)?;
        Ok(true)
    }
}

impl StreamTask {
    pub(super) async fn retry_fills(
        &self,
        epoch: u64,
        pending: &mut PendingFills,
    ) -> anyhow::Result<bool> {
        let targets: Vec<_> = pending
            .orders
            .values()
            .map(|order| order.report.clone())
            .collect();
        let mut results = stream::iter(targets)
            .map(|report| async move {
                let fills = order_fills(&self.http, &report).await;
                (report.venue_order_id, fills)
            })
            .buffer_unordered(MAX_ORDER_LOOKUPS);
        let mut error = None;
        while let Some((venue, result)) = results.next().await {
            let mut state = lock_state(&self.state)?;
            if !self.session.is_current(epoch) {
                return Ok(false);
            }
            match result {
                Ok(fills) => {
                    let order = pending.orders[&venue].order.clone();
                    pending.apply(&mut state, &self.emitter, order, fills)?;
                }
                Err(e) => {
                    // Deliver successful reads for other orders before reporting a failed read.
                    if error.as_ref().is_none_or(retryable_recovery_error) {
                        error =
                            Some(e.context(format!("Alpaca fill query failed for order {venue}")));
                    }
                }
            }
        }
        match error {
            Some(error) => Err(error.context(pending.incomplete())),
            None => Ok(true),
        }
    }
}

fn publish_fills(
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
    fills: Vec<FillReport>,
) -> anyhow::Result<()> {
    for fill in fills {
        emitter.try_send_execution_report(ExecutionReport::Fill(Box::new(fill.clone())))?;
        state.remember_fill(&fill);
    }
    Ok(())
}

/// Retains newly observed fills for this order and returns their total with known fills.
pub(super) fn accounted_qty(
    report: &OrderStatusReport,
    mut known: Decimal,
    seen: &HashSet<TradeId>,
    fills: &mut Vec<FillReport>,
) -> Decimal {
    let mut unique = HashSet::new();
    fills.retain(|fill| {
        let new = fill.venue_order_id == report.venue_order_id
            && fill.instrument_id == report.instrument_id
            && fill.account_id == report.account_id
            && Some(fill.order_side) == report.order_side
            && !fill.last_qty.is_zero()
            && !seen.contains(&fill.trade_id)
            && unique.insert(fill.trade_id);
        if new {
            known += fill.last_qty.as_decimal();
        }
        new
    });
    known
}
