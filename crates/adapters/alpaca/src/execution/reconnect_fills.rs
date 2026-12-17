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
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::ensure;
use futures_util::{
    FutureExt, Stream, StreamExt,
    stream::{self, BoxStream},
};
use nautilus_common::messages::ExecutionReport;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{ClientOrderId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
};
use nautilus_network::backoff::ExponentialBackoff;
use rust_decimal::Decimal;
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    RecoveryAttempt, lock_state, now, order_fills,
    reconciliation::{FillCoverage, MAX_ORDER_LOOKUPS},
    recovery_backoff,
    reports::{self, BrokerOrder},
    retryable_recovery_error,
    updates::{FillEvidence, OrderState, TradeUpdate},
};
use crate::http::AlpacaHttpClient;

const FILL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) type FillQuantities = BTreeMap<VenueOrderId, Decimal>;

#[derive(Debug)]
struct PendingOrder {
    order: BrokerOrder,
    report: OrderStatusReport,
    expected: Option<FillQuantities>,
    missing: FillQuantities,
    reads: DropGuard,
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

    // A shared-account cash order must not prevent recovery of tracked orders.
    pub(super) fn discard_unresolved_notionals(&mut self) {
        self.orders.retain(|venue, pending| {
            if pending.order.is_notional() {
                log::warn!("Incomplete execution history for Alpaca notional order {venue}");
                return false;
            }
            true
        });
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
        if order.unknown_notional_quantity() {
            order.warn_unknown_quantity();
            return Ok(());
        }
        let Some(mut report) =
            state.order_report(&order, emitter.account_id(), self.query_client, now())?
        else {
            self.orders.remove(&venue);
            return publish_fills(state, emitter, fills);
        };
        let pending = self.orders.remove(&venue);
        let was_pending = pending.is_some();
        let (expected, reads) = if let Some(previous) = pending {
            if report.ts_last < previous.report.ts_last
                || report.filled_qty < previous.report.filled_qty
                || (previous.report.order_status.is_closed() && !report.order_status.is_closed())
            {
                order = previous.order;
                report = previous.report;
            }
            (previous.expected, Some(previous.reads))
        } else {
            (None, None)
        };

        state.confirm_replacement(&order, emitter, None)?;
        let confirms_venue =
            report.client_order_id.and_then(|id| state.venue_for(id)) == Some(venue);
        let notional = order.is_notional();
        let evidence = if notional {
            None
        } else {
            state.fill_evidence(&report)
        };
        if notional
            || (order.supports_fill_recovery()
                && (confirms_venue || order.confirmed_predecessor().is_some())
                && evidence.is_some())
        {
            // For an external notional order no partial could be published before the
            // total was known. Each attempt must cover the complete UUID history.
            let mut missing = missing_fills(
                state,
                &report,
                evidence.as_ref(),
                expected.as_ref(),
                &mut fills,
            );
            if !notional && !confirms_venue && missing.is_empty() {
                missing.insert(venue, Decimal::ZERO);
            }
            if !missing.is_empty() {
                if !notional {
                    fills.retain(|fill| {
                        state.client_for(fill.venue_order_id) == report.client_order_id
                    });
                    publish_fills(state, emitter, fills)?;
                }
                self.orders.insert(
                    venue,
                    PendingOrder {
                        order,
                        report,
                        expected,
                        missing,
                        reads: reads.unwrap_or_else(|| CancellationToken::new().drop_guard()),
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

    /// Returns the UUID only when a private update opens a new fill gap.
    pub(super) fn handle_stream(
        &mut self,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        update: &TradeUpdate,
    ) -> anyhow::Result<Option<VenueOrderId>> {
        if self.apply_update(state, emitter, update)? || !state.handle(update, emitter)? {
            return Ok(None);
        }
        self.apply(state, emitter, update.order.clone(), Vec::new())?;
        Ok(Some(update.order.venue_id()?))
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
        let mut results = self.reads(http, &*lock_state(state)?);
        let mut error = None;
        while let Some((venue, step)) = results.next().await {
            let mut state = lock_state(state)?;
            if !is_current() {
                return Ok(false);
            }
            match step {
                Ok(step) => self.apply_step(venue, step, &mut state, emitter)?,
                Err(e) => remember_error(
                    &mut error,
                    e.context(format!("Alpaca fill recovery failed for order {venue}")),
                ),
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

    pub(super) fn reads<'a>(
        &self,
        http: &'a AlpacaHttpClient,
        state: &OrderState,
    ) -> BoxStream<'a, ReadStep> {
        let requests: Vec<_> = self
            .orders
            .values()
            .map(|pending| {
                let canceled = pending.reads.token().clone();
                pending
                    .reads(http, state, Arc::clone(&self.predecessors))
                    .take_until(canceled.cancelled_owned())
                    .boxed()
            })
            .collect();
        stream::iter(requests)
            .flatten_unordered(MAX_ORDER_LOOKUPS)
            .boxed()
    }

    pub(super) fn apply_step(
        &mut self,
        venue: VenueOrderId,
        step: RecoveryStep,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let Some(pending) = self.orders.get_mut(&venue) else {
            if let RecoveryStep::Fills(fills) = step {
                publish_fills(state, emitter, fills)?;
            }
            return Ok(());
        };
        let fills = match step {
            RecoveryStep::Plan(history, expected) => {
                bind_replacements(&history, state, emitter)?;
                pending.expected = Some(expected);
                Vec::new()
            }
            RecoveryStep::Fills(fills) => fills,
        };
        let order = pending.order.clone();
        self.apply(state, emitter, order, fills)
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
            let Some(previous) = rows.get(id).filter(|row| row.links_to(next)) else {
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

pub(super) enum RecoveryStep {
    Plan(Vec<BrokerOrder>, FillQuantities),
    Fills(Vec<FillReport>),
}

pub(super) type ReadStep = (VenueOrderId, anyhow::Result<RecoveryStep>);

/// Independent budget for a live order. Reconnect recovery owns the session-wide deadline.
pub(super) struct LiveFillRetry {
    venue: VenueOrderId,
    attempt: RecoveryAttempt,
    deadline: Instant,
    backoff: ExponentialBackoff,
}

impl LiveFillRetry {
    pub(super) fn new(venue: VenueOrderId, epoch: u64) -> anyhow::Result<Self> {
        Ok(Self {
            venue,
            attempt: RecoveryAttempt::new(epoch),
            deadline: Instant::now() + FILL_RECOVERY_TIMEOUT,
            backoff: recovery_backoff()?,
        })
    }

    pub(super) fn read<'a>(
        self,
        http: &'a AlpacaHttpClient,
        pending: &PendingFills,
        state: &OrderState,
    ) -> Option<impl Future<Output = (Self, Vec<ReadStep>)> + use<'a>> {
        let order = pending.orders.get(&self.venue)?;
        let reads = order.reads(http, state, Arc::clone(&pending.predecessors));
        let settled = order.reads.token().clone();
        Some(async move {
            let steps = async {
                tokio::time::sleep_until(self.attempt.deadline).await;
                reads
            }
            .flatten_stream()
            .take_until(tokio::time::sleep_until(self.deadline))
            .take_until(settled.cancelled_owned())
            .collect()
            .await;
            (self, steps)
        })
    }

    pub(super) fn finish(
        mut self,
        steps: Vec<ReadStep>,
        pending: &mut PendingFills,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        is_current: impl FnOnce(u64) -> bool,
    ) -> Option<Self> {
        if !is_current(self.attempt.epoch) {
            return None;
        }
        let mut failure = None;
        for (venue, step) in steps {
            if let Err(e) = step.and_then(|step| pending.apply_step(venue, step, state, emitter)) {
                remember_error(&mut failure, e);
            }
        }
        let order = pending.orders.get(&self.venue)?;
        let permanent = failure
            .as_ref()
            .is_some_and(|err| !retryable_recovery_error(err));
        let error = failure.unwrap_or_else(|| anyhow::anyhow!("Alpaca fill history is incomplete"));
        if Instant::now() >= self.deadline || permanent {
            log::warn!(
                "Alpaca live fill recovery stopped for {} (cumulative {}, missing {:?}): {error:#}",
                self.venue,
                order.report.filled_qty,
                order.missing
            );
            if order.order.is_notional() {
                pending.orders.remove(&self.venue);
            }
            return None;
        }
        self.attempt
            .schedule_retry(&error, self.backoff.next_duration(), jiff::Timestamp::now());
        Some(self)
    }
}

impl PendingOrder {
    fn reads<'a>(
        &self,
        http: &'a AlpacaHttpClient,
        state: &OrderState,
        predecessors: Arc<BTreeMap<String, BrokerOrder>>,
    ) -> BoxStream<'a, ReadStep> {
        let order = self.order.clone();
        let report = self.report.clone();
        let expected = self.expected.clone();
        let known = if order.is_notional() {
            Some(HashMap::new())
        } else {
            state.fill_evidence(&report).map(|e| e.by_venue.clone())
        };
        async move {
            recovery_reads(
                http,
                &order,
                report,
                expected,
                &predecessors,
                known.as_ref(),
            )
            .await
        }
        .flatten_stream()
        .boxed()
    }
}

/// Plans one pass over a logical order and reads only the UUIDs with missing executions.
pub(super) async fn recovery_reads<'a>(
    http: &'a AlpacaHttpClient,
    order: &BrokerOrder,
    report: OrderStatusReport,
    expected: Option<FillQuantities>,
    predecessors: &BTreeMap<String, BrokerOrder>,
    known: Option<&HashMap<VenueOrderId, Decimal>>,
) -> impl Stream<Item = ReadStep> + use<'a> {
    let venue = report.venue_order_id;
    let plan = recovery_plan(http, order, &report, expected, predecessors).await;
    let targets: Vec<_> = match (&plan, known) {
        (Ok((_, expected)), Some(known)) => {
            missing_quantities(expected, known).into_keys().collect()
        }
        _ => Vec::new(),
    };
    stream::iter([(
        venue,
        plan.map(|(history, expected)| RecoveryStep::Plan(history, expected)),
    )])
    .chain(stream::iter(targets).then(move |id| {
        let report = report.clone();
        async move {
            (
                venue,
                order_fills(http, &report, id)
                    .await
                    .map(RecoveryStep::Fills)
                    .map_err(|e| e.context(format!("Alpaca fill query failed for order {id}"))),
            )
        }
    }))
}

fn missing_quantities(
    expected: &FillQuantities,
    known: &HashMap<VenueOrderId, Decimal>,
) -> FillQuantities {
    expected
        .iter()
        .filter_map(|(&venue, qty)| {
            let gap = *qty - known.get(&venue).copied().unwrap_or_default();
            (gap > Decimal::ZERO).then_some((venue, gap))
        })
        .collect()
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
            previous.id == *id && previous.links_to(&next),
            "Alpaca order {id} does not confirm replacement {}",
            next.id,
        );
        rows.push(previous.clone());
        next = previous;
    }
    rows.reverse();
    Ok(rows)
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
    evidence: Option<&FillEvidence<'_>>,
    expected: Option<&FillQuantities>,
    fills: &mut Vec<FillReport>,
) -> FillQuantities {
    let mut added = FillCoverage::default();
    fills.retain_mut(|fill| {
        let belongs = fill.venue_order_id == report.venue_order_id
            || (evidence.is_some()
                && state.is_superseded(fill.venue_order_id)
                && state.client_for(fill.venue_order_id) == report.client_order_id);
        let new = belongs
            && fill.instrument_id == report.instrument_id
            && fill.account_id == report.account_id
            && Some(fill.order_side) == report.order_side
            && !fill.last_qty.is_zero()
            && !evidence.is_some_and(|e| e.seen.contains(&fill.trade_id))
            && added.record(fill);

        if new {
            fill.client_order_id = report.client_order_id;
        }
        new
    });
    fills.sort_unstable_by_key(|fill| (fill.ts_event, fill.trade_id));

    if let (Some(expected), Some(evidence)) = (expected, evidence) {
        let mut expected = expected.clone();
        set_current_target(report, &mut expected);

        for (&venue, &qty) in evidence.by_venue {
            *added.by_venue.entry(venue).or_default() += qty;
        }
        missing_quantities(&expected, &added.by_venue)
    } else {
        let accounted =
            evidence.map_or(Decimal::ZERO, |e| e.total) + added.by_venue.values().sum::<Decimal>();
        let gap = report.filled_qty.as_decimal() - accounted;
        if evidence.is_none() && gap < Decimal::ZERO {
            log::warn!(
                "Excess fills for Alpaca notional order {}",
                report.venue_order_id
            );
            return BTreeMap::from([(report.venue_order_id, gap)]);
        }
        if gap > Decimal::ZERO {
            return BTreeMap::from([(report.venue_order_id, gap)]);
        }
        BTreeMap::new()
    }
}
