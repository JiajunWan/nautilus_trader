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
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::ensure;
use futures_util::{FutureExt, StreamExt, stream};
use nautilus_common::messages::ExecutionReport;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{ClientOrderId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;
use tokio::time::Instant;

use super::{
    lock_state, now, order_fills,
    reconciliation::MAX_ORDER_LOOKUPS,
    reports::{self, BrokerOrder},
    retryable_recovery_error,
    updates::{FillEvidence, OrderState, TradeUpdate},
};
use crate::http::AlpacaHttpClient;

const FILL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

type FillQuantities = BTreeMap<VenueOrderId, Decimal>;

#[derive(Debug)]
struct PendingOrder {
    order: BrokerOrder,
    report: OrderStatusReport,
    expected: Option<FillQuantities>,
    missing: FillQuantities,
}

#[derive(Debug, Default)]
pub(super) struct PendingFills {
    orders: BTreeMap<VenueOrderId, PendingOrder>,
    predecessors: Arc<BTreeMap<String, BrokerOrder>>,
    query_client: Option<ClientOrderId>,
    pub(super) deadline: Option<Instant>,
}

impl PendingFills {
    pub(super) fn query(client_id: ClientOrderId) -> Self {
        Self {
            query_client: Some(client_id),
            ..Self::default()
        }
    }

    pub(super) fn start(&mut self) {
        self.deadline = Some(Instant::now() + FILL_RECOVERY_TIMEOUT);
    }

    pub(super) fn set_predecessors(&mut self, orders: BTreeMap<String, BrokerOrder>) {
        self.predecessors = if self.is_empty() {
            Arc::default()
        } else {
            Arc::new(orders)
        };
    }

    pub(super) fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    pub(super) fn incomplete(&self) -> anyhow::Error {
        let missing: Vec<_> = self
            .orders
            .values()
            .take(5)
            .flat_map(|order| {
                order
                    .missing
                    .iter()
                    .map(|(venue, qty)| format!("{venue}: {qty}"))
            })
            .collect();
        anyhow::anyhow!(
            "Alpaca fill recovery incomplete for {} order(s); missing quantities ({}): {}",
            self.orders.len(),
            if self
                .orders
                .values()
                .any(|order| order.expected.is_none() && order.order.replaces.is_some())
            {
                "includes replacement totals"
            } else {
                "by venue order"
            },
            missing.join(", "),
        )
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
        let Some(mut report) =
            state.order_report(&order, emitter.account_id(), self.query_client, now())?
        else {
            return publish_fills(state, emitter, fills);
        };
        let was_pending = pending.is_some();
        let mut expected = None;
        if let Some(previous) = pending {
            expected = previous.expected;
            if report.ts_last < previous.report.ts_last
                || report.filled_qty < previous.report.filled_qty
                || (previous.report.order_status.is_closed() && !report.order_status.is_closed())
            {
                order = previous.order;
                report = previous.report;
            }
        }

        state.confirm_replacement(&order, emitter, None)?;
        let confirms_venue =
            report.client_order_id.and_then(|id| state.venue_for(id)) == Some(venue);
        if order.supports_fill_recovery()
            && (confirms_venue || order.confirmed_predecessor().is_some())
            && let Some(evidence) = state.fill_evidence(&report)
        {
            let mut missing =
                missing_fills(state, &report, &evidence, expected.as_ref(), &mut fills);
            if !confirms_venue || !missing.is_empty() {
                // A successor that could not be bound needs the intervening broker rows.
                if !confirms_venue && missing.is_empty() {
                    missing.insert(venue, Decimal::ZERO);
                }
                fills
                    .retain(|fill| state.client_for(fill.venue_order_id) == report.client_order_id);
                publish_fills(state, emitter, fills)?;
                self.orders.insert(
                    venue,
                    PendingOrder {
                        order,
                        report,
                        expected,
                        missing,
                    },
                );
                return Ok(());
            }
        } else if was_pending {
            // The order closed or changed binding while its fills were in flight.
            return publish_fills(state, emitter, fills);
        }

        for fill in &mut fills {
            fill.client_order_id = report.client_order_id;
        }
        if self.query_client.is_some() {
            state.remember_advanced_instructions(&order)?;
            state.observe_cancel(&order)?;
        } else {
            state.apply_snapshot(&order, &report)?;
        }
        state.remember_report_acceptance(&report);
        let execution_report = if self.query_client.is_some() && fills.is_empty() {
            ExecutionReport::Order(Box::new(report))
        } else {
            for fill in &fills {
                state.remember_fill(fill);
            }
            ExecutionReport::OrderWithFills(Box::new(report), fills)
        };
        emitter.try_send_execution_report(execution_report)
    }

    pub(super) fn apply_update(
        &mut self,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        update: &TradeUpdate,
    ) -> anyhow::Result<bool> {
        if self.is_empty() || !update.carries_fill_evidence() {
            return Ok(false);
        }
        let venue = update.order.venue_id()?;
        let order = if self.orders.contains_key(&venue) {
            update.order.clone()
        } else if update.is_fill()
            && state.is_superseded(venue)
            && let Some(active) = state.client_for(venue).and_then(|id| state.venue_for(id))
            && let Some(pending) = self.orders.get(&active)
        {
            pending.order.clone()
        } else {
            return Ok(false);
        };
        let ts_event = update.ts_event()?;
        state.confirm_replacement(&order, emitter, Some(ts_event))?;
        let fills = if update.is_fill() {
            vec![update.fill(emitter, state.client_for(venue), ts_event)?]
        } else {
            Vec::new()
        };
        self.apply(state, emitter, order, fills)?;
        Ok(true)
    }

    pub(super) async fn retry(
        &mut self,
        http: &AlpacaHttpClient,
        state: &Mutex<OrderState>,
        emitter: &ExecutionEventEmitter,
        is_current: impl Fn() -> bool,
    ) -> anyhow::Result<bool> {
        let requests = {
            let state = lock_state(state)?;
            self.orders
                .values()
                .map(|pending| {
                    let evidence = state.fill_evidence(&pending.report);
                    (
                        pending.order.clone(),
                        pending.report.clone(),
                        pending.expected.clone(),
                        evidence.map(|e| e.by_venue.clone()),
                    )
                })
                .collect::<Vec<_>>()
        };
        let predecessors = Arc::clone(&self.predecessors);
        let mut results = stream::iter(requests)
            .map(|(order, report, expected, known)| {
                let predecessors = &predecessors;
                async move {
                    let venue = report.venue_order_id;
                    let plan = recovery_plan(http, &order, &report, expected, predecessors).await;
                    let targets: Vec<_> = match (&plan, known) {
                        (Ok((_, expected)), Some(known)) => expected
                            .iter()
                            .filter(|(id, qty)| **qty > known.get(id).copied().unwrap_or_default())
                            .map(|(&id, _)| id)
                            .collect(),
                        _ => Vec::new(),
                    };
                    stream::iter([(venue, RecoveryStep::Plan(plan))]).chain(
                        stream::iter(targets).then(move |id| {
                            let report = report.clone();
                            async move {
                                let result = order_fills(http, &report, id).await.map_err(|e| {
                                    e.context(format!("Alpaca fill query failed for order {id}"))
                                });
                                (venue, RecoveryStep::Fills(result))
                            }
                        }),
                    )
                }
                .flatten_stream()
                .boxed()
            })
            .flatten_unordered(MAX_ORDER_LOOKUPS);
        let mut error = None;
        while let Some((venue, result)) = results.next().await {
            let mut state = lock_state(state)?;
            if !is_current() {
                return Ok(false);
            }
            match result {
                RecoveryStep::Plan(Ok((history, expected))) => {
                    bind_replacements(&history, &mut state, emitter)?;
                    let Some(pending) = self.orders.get_mut(&venue) else {
                        continue;
                    };
                    pending.expected = Some(expected);
                    let order = pending.order.clone();
                    self.apply(&mut state, emitter, order, Vec::new())?;
                }
                RecoveryStep::Fills(Ok(fills)) => {
                    if let Some(pending) = self.orders.get(&venue) {
                        let order = pending.order.clone();
                        self.apply(&mut state, emitter, order, fills)?;
                    } else {
                        // Core deduplicates executions if the order settled during the read.
                        publish_fills(&mut state, emitter, fills)?;
                    }
                }
                RecoveryStep::Plan(Err(e)) | RecoveryStep::Fills(Err(e)) => {
                    remember_error(
                        &mut error,
                        e.context(format!("Alpaca fill recovery failed for order {venue}")),
                    );
                }
            }
        }
        if self.is_empty() {
            self.predecessors = Arc::default();
        }
        match error {
            Some(error) if !self.is_empty() => Err(error.context(self.incomplete())),
            _ => Ok(true),
        }
    }
}

pub(super) fn bind_snapshot_replacements(
    rows: &BTreeMap<String, BrokerOrder>,
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
) -> anyhow::Result<()> {
    for tip in rows
        .values()
        .filter(|order| order.confirmed_predecessor().is_some())
    {
        let mut chain = vec![tip];
        let mut next = tip;
        while let Some(id) = &next.replaces {
            if state.client_for(VenueOrderId::new_checked(id)?).is_some() {
                break;
            }
            let Some(previous) = rows.get(id).filter(|row| links_to(row, next)) else {
                break;
            };
            if chain.iter().any(|row| row.id == previous.id) {
                break;
            }
            chain.push(previous);
            next = previous;
        }
        bind_replacements(chain.into_iter().rev(), state, emitter)?;
    }
    Ok(())
}

fn bind_replacements<'a>(
    rows: impl IntoIterator<Item = &'a BrokerOrder>,
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
) -> anyhow::Result<()> {
    for row in rows {
        if let Some(previous) = &row.replaces {
            state.bind_replacement(row, previous, emitter, None)?;
        }
    }
    Ok(())
}

fn remember_error(error: &mut Option<anyhow::Error>, next: anyhow::Error) {
    // A permanent failure takes precedence after all successful reads have been delivered.
    if error.as_ref().is_none_or(retryable_recovery_error) {
        *error = Some(next);
    }
}

enum RecoveryStep {
    Plan(anyhow::Result<(Vec<BrokerOrder>, FillQuantities)>),
    Fills(anyhow::Result<Vec<FillReport>>),
}

async fn recovery_plan(
    http: &AlpacaHttpClient,
    order: &BrokerOrder,
    report: &OrderStatusReport,
    expected: Option<FillQuantities>,
    predecessors: &BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<(Vec<BrokerOrder>, FillQuantities)> {
    let mut history = Vec::new();
    let mut expected = match expected {
        Some(expected) => expected,
        None => {
            history = replacement_history(http, order, predecessors).await?;
            let mut expected = BTreeMap::new();
            let mut previous_qty = Decimal::ZERO;
            for row in &history {
                expected.insert(
                    row.venue_id()?,
                    (row.filled_qty - previous_qty).max(Decimal::ZERO),
                );
                previous_qty = row.filled_qty;
            }
            expected
        }
    };
    set_current_target(report, &mut expected);
    Ok((history, expected))
}

async fn replacement_history(
    http: &AlpacaHttpClient,
    order: &BrokerOrder,
    predecessors: &BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<Vec<BrokerOrder>> {
    let mut rows = Vec::new();
    let mut next = order.clone();
    let mut seen = HashSet::from([order.venue_id()?]);
    while let Some(id) = &next.replaces {
        let venue = VenueOrderId::new_checked(id)?;
        ensure!(
            seen.insert(venue),
            "Cycle in Alpaca replacement history for {}",
            order.id
        );
        let previous = match predecessors.get(id) {
            Some(row) => row.clone(),
            None => reports::exact_order(http, venue).await?,
        };
        ensure!(
            previous.id == *id && links_to(&previous, &next),
            "Alpaca order {id} does not confirm replacement {}",
            next.id,
        );
        rows.push(previous.clone());
        next = previous;
    }
    rows.reverse();
    Ok(rows)
}

fn links_to(previous: &BrokerOrder, next: &BrokerOrder) -> bool {
    previous.replaced_by.as_deref() == Some(next.id.as_str())
        && previous.symbol == next.symbol
        && previous.side == next.side
}

fn set_current_target(report: &OrderStatusReport, expected: &mut FillQuantities) {
    // Alpaca reports lifetime fills on each successive row. Activities carry only
    // the actual execution quantity for their own UUID.
    let previous_qty: Decimal = expected
        .iter()
        .filter(|(venue, _)| **venue != report.venue_order_id)
        .map(|(_, qty)| qty)
        .sum();
    expected.insert(
        report.venue_order_id,
        (report.filled_qty.as_decimal() - previous_qty).max(Decimal::ZERO),
    );
}

fn publish_fills(
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
    fills: Vec<FillReport>,
) -> anyhow::Result<()> {
    for fill in fills {
        if state.has_fill(&fill) {
            continue;
        }
        emitter.try_send_execution_report(ExecutionReport::Fill(Box::new(fill.clone())))?;
        state.remember_fill(&fill);
    }
    Ok(())
}

fn missing_fills(
    state: &OrderState,
    report: &OrderStatusReport,
    evidence: &FillEvidence<'_>,
    expected: Option<&FillQuantities>,
    fills: &mut Vec<FillReport>,
) -> FillQuantities {
    let mut new_by_venue = HashMap::<_, Decimal>::new();
    let mut seen = HashSet::new();
    fills.retain_mut(|fill| {
        let belongs = fill.venue_order_id == report.venue_order_id
            || (state.is_superseded(fill.venue_order_id)
                && state.client_for(fill.venue_order_id) == report.client_order_id);
        let new = belongs
            && fill.instrument_id == report.instrument_id
            && fill.account_id == report.account_id
            && Some(fill.order_side) == report.order_side
            && !fill.last_qty.is_zero()
            && !evidence.seen.contains(&fill.trade_id)
            && seen.insert(fill.trade_id);
        if new {
            fill.client_order_id = report.client_order_id;
            *new_by_venue.entry(fill.venue_order_id).or_default() += fill.last_qty.as_decimal();
        }
        new
    });
    fills.sort_unstable_by_key(|fill| (fill.ts_event, fill.trade_id));

    if let Some(expected) = expected {
        let mut expected = expected.clone();
        set_current_target(report, &mut expected);
        expected
            .into_iter()
            .filter_map(|(venue, expected)| {
                let known = evidence.by_venue.get(&venue).copied().unwrap_or_default()
                    + new_by_venue.get(&venue).copied().unwrap_or_default();
                (expected > known).then(|| (venue, expected - known))
            })
            .collect()
    } else {
        let accounted = evidence.total + new_by_venue.values().sum::<Decimal>();
        let gap = report.filled_qty.as_decimal() - accounted;
        if gap > Decimal::ZERO {
            return BTreeMap::from([(report.venue_order_id, gap)]);
        }
        BTreeMap::new()
    }
}
