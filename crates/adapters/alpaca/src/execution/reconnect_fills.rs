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
    collections::{BTreeMap, HashMap, btree_map::Entry},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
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
    recovery_backoff, replacements,
    reports::{BrokerOrder, FillProgress},
    retryable_recovery_error,
    updates::{FillDeliveryFailed, FillEvidence, OrderState, TradeUpdate},
};
use crate::http::AlpacaHttpClient;

const FILL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) type FillQuantities = BTreeMap<VenueOrderId, Decimal>;

#[derive(Debug)]
pub(super) struct PendingOrder {
    order: BrokerOrder,
    report: OrderStatusReport,
    expected: Option<FillQuantities>,
    missing: FillQuantities,
    reads: Option<DropGuard>,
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

    /// Hands a tracked query's missing fills to the same worker as private updates.
    pub(super) fn defer_query(&mut self, state: &mut OrderState) {
        if let Some(entry) = self.orders.first_entry()
            && !entry.get().order.is_notional()
        {
            entry.remove().merge_into(&mut state.query_fill_gaps);
            state.fill_gap_ready.notify_one();
        }
    }

    /// Keeps the validated execution target even if a replacement is now working.
    pub(super) fn resume_query(
        &mut self,
        state: &OrderState,
        query: PendingOrder,
    ) -> Option<VenueOrderId> {
        let venue = query.report.venue_order_id;
        if state.fill_evidence(&query.report).is_none() {
            self.orders.remove(&venue);
            return None;
        }
        let pending = query.merge_into(&mut self.orders);
        pending.reads.is_none().then_some(venue)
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

    pub(super) fn discard_failed_notional(&mut self, venue: VenueOrderId) -> bool {
        if self
            .orders
            .get(&venue)
            .is_some_and(|pending| pending.order.is_notional())
        {
            self.orders.remove(&venue);
            return true;
        }
        false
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
            if previous.keep_over(&order, &report) {
                order = previous.order;
                report = previous.report;
            }
            (previous.expected, previous.reads)
        } else {
            (None, None)
        };

        state.confirm_replacement(&order, emitter, None)?;
        let notional = order.is_notional();
        if !notional {
            state.confirm_submission(&order, &report, emitter)?;
        }
        let bound = report.client_order_id.and_then(|id| state.venue_for(id));
        let confirms_venue = bound == Some(venue);
        let evidence = if notional {
            None
        } else {
            state.fill_evidence(&report)
        };
        if notional
            || (order.supports_fill_recovery(bound)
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
                    state.remember_advanced_instructions(&order)?;
                    state.accept_before_fills(&report, emitter);
                    state.observe_cancel(&order)?;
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
                        reads,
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

        if self.query_client.is_none() {
            state.prepare_external_import(&order, &mut report);
            state.apply_snapshot(&order, &report)?;
        }

        // A partial status would retire the node's cancel queries before the outcome is known
        let fills_only = state.partial_fill_during_cancel(&report);
        state.remember_report_acceptance(&report);
        if self.query_client.is_some() {
            state.observe_external_replacement(&report);
            state.remember_advanced_instructions(&order)?;
            state.observe_cancel(&order)?;
        }

        if fills_only {
            return publish_fills(state, emitter, fills);
        }

        let execution_report = if self.query_client.is_some() && fills.is_empty() {
            ExecutionReport::Order(Box::new(report))
        } else {
            for fill in &fills {
                state.remember_fill(fill);
            }
            ExecutionReport::OrderWithFills(Box::new(report), fills)
        };
        emitter
            .try_send_execution_report(execution_report)
            .context(FillDeliveryFailed)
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
        self.open_gap(state, emitter, update.order.clone())
    }

    pub(super) fn open_gap(
        &mut self,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        order: BrokerOrder,
    ) -> anyhow::Result<Option<VenueOrderId>> {
        let venue = order.venue_id()?;
        if state
            .client_for(venue)
            .is_some_and(|id| state.is_terminal(id))
        {
            self.orders.remove(&venue);
            return Ok(None);
        }
        self.apply(state, emitter, order, Vec::new())?;
        Ok(self
            .orders
            .get(&venue)
            .is_some_and(|order| order.reads.is_none())
            .then_some(venue))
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
        let superseded = state.is_superseded(venue);
        let order = if !superseded && self.orders.contains_key(&venue) {
            update.order.clone()
        } else if update.is_fill()
            && superseded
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

    /// Reads standalone queries and external cash orders directly.
    pub(super) async fn finish_query(
        mut self,
        http: &AlpacaHttpClient,
        state: &Mutex<OrderState>,
        emitter: &ExecutionEventEmitter,
        is_current: impl Fn() -> bool,
    ) -> anyhow::Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let mut results = self.reads(http, &*lock_state(state)?);
        let mut error = None;
        while let Some((venue, step)) = results.next().await {
            let mut state = lock_state(state)?;
            if !is_current() {
                return Ok(());
            }
            match step {
                Ok(step) => self.apply_step(venue, step, &mut state, emitter)?,
                Err(e) => remember_error(
                    &mut error,
                    e.context(format!("Alpaca fill recovery failed for order {venue}")),
                ),
            }
        }
        match error {
            _ if self.is_empty() => Ok(()),
            Some(e) => Err(e.context(self.incomplete())),
            None => Err(self.incomplete()),
        }
    }

    pub(super) fn reads<'a>(
        &mut self,
        http: &'a AlpacaHttpClient,
        state: &OrderState,
    ) -> BoxStream<'a, ReadStep> {
        let requests: Vec<_> = self
            .orders
            .values_mut()
            .map(|pending| {
                let canceled = pending.read_token();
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
            if let RecoveryStep::Fills(fills, _) = step {
                publish_fills(state, emitter, fills)?;
            }
            return Ok(());
        };
        let superseded = state.is_superseded(venue);
        let mut fills = match step {
            RecoveryStep::Plan(history, expected) => {
                if !superseded && !history.is_empty() {
                    let chain: Vec<_> = history.iter().chain([&pending.order]).collect();
                    replacements::bind_chain(&chain, state, emitter)?;
                }

                pending.expected = Some(expected);
                Vec::new()
            }
            RecoveryStep::Fills(fills, _) => fills,
        };

        // Recover outstanding fills without applying the predecessor's stale status
        if superseded && let Some(evidence) = state.fill_evidence(&pending.report) {
            pending.missing = missing_fills(
                state,
                &pending.report,
                Some(&evidence),
                pending.expected.as_ref(),
                &mut fills,
            );
            if pending.missing.is_empty() {
                self.orders.remove(&venue);
            }
            return publish_fills(state, emitter, fills);
        }

        let order = pending.order.clone();
        self.apply(state, emitter, order, fills)
    }
}

fn remember_error(error: &mut Option<anyhow::Error>, next: anyhow::Error) {
    // A permanent failure takes precedence after all successful reads have been delivered.
    if error.as_ref().is_none_or(retryable_recovery_error) {
        *error = Some(next);
    }
}

pub(super) enum RecoveryStep {
    Plan(Vec<BrokerOrder>, FillQuantities),
    Fills(Vec<FillReport>, Option<FillProgress>),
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
        pending: &mut PendingFills,
        state: &OrderState,
    ) -> Option<impl Future<Output = Option<(Self, Vec<ReadStep>)>> + use<'a>> {
        let order = pending.orders.get_mut(&self.venue)?;
        let settled = order.read_token();
        let reads = order.reads(http, state, Arc::clone(&pending.predecessors));
        Some(async move {
            let steps = async {
                tokio::time::sleep_until(self.attempt.deadline).await;
                reads
            }
            .flatten_stream()
            .take_until(tokio::time::sleep_until(self.deadline))
            .take_until(settled.cancelled())
            .collect()
            .await;
            // A later partial fill can open another gap under the same UUID
            (!settled.is_cancelled()).then_some((self, steps))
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
        let order = pending.orders.get_mut(&self.venue)?;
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
            } else {
                // Keep the closing row for a late fill or a fresh explicit query
                order.reads = None;
            }
            return None;
        }
        self.attempt
            .schedule_retry(&error, self.backoff.next_duration(), jiff::Timestamp::now());
        Some(self)
    }
}

impl PendingOrder {
    fn keep_over(&self, order: &BrokerOrder, report: &OrderStatusReport) -> bool {
        order.repeats_close(&self.order)
            || report.ts_last < self.report.ts_last
            || report.filled_qty < self.report.filled_qty
            || (self.report.order_status.is_closed() && !report.order_status.is_closed())
    }

    // A newer query updates the target without replacing the read or its recovery plan
    fn merge_into(self, orders: &mut BTreeMap<VenueOrderId, Self>) -> &mut Self {
        match orders.entry(self.report.venue_order_id) {
            Entry::Vacant(entry) => entry.insert(self),
            Entry::Occupied(entry) => {
                let pending = entry.into_mut();
                if !pending.keep_over(&self.order, &self.report) {
                    pending.order = self.order;
                    pending.report = self.report;
                    pending.missing = self.missing;
                }
                pending
            }
        }
    }

    fn read_token(&mut self) -> CancellationToken {
        self.reads
            .get_or_insert_with(|| CancellationToken::new().drop_guard())
            .token()
            .clone()
    }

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
                    .map(|(fills, progress)| RecoveryStep::Fills(fills, progress))
                    .map_err(|e| e.context(format!("Alpaca fill query failed for order {id}"))),
            )
        }
    }))
}

pub(super) fn missing_quantities(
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

/// Converts the lifetime totals in an oldest-first chain to quantities executed per UUID.
pub(super) fn predecessor_quantities<'a>(
    history: impl IntoIterator<Item = &'a BrokerOrder>,
) -> anyhow::Result<FillQuantities> {
    let mut expected = FillQuantities::new();
    let mut previous = Decimal::ZERO;
    for row in history {
        expected.insert(
            row.venue_id()?,
            (row.filled_qty - previous).max(Decimal::ZERO),
        );
        previous = row.filled_qty;
    }
    Ok(expected)
}

pub(super) async fn predecessor_plan(
    http: &AlpacaHttpClient,
    order: &BrokerOrder,
    predecessors: &BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<(Vec<BrokerOrder>, FillQuantities)> {
    let history = replacements::read_history(http, order, predecessors).await?;
    let expected = predecessor_quantities(&history)?;
    Ok((history, expected))
}

async fn recovery_plan(
    http: &AlpacaHttpClient,
    order: &BrokerOrder,
    report: &OrderStatusReport,
    expected: Option<FillQuantities>,
    predecessors: &BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<(Vec<BrokerOrder>, FillQuantities)> {
    let (history, mut expected) = match expected {
        Some(expected) => (Vec::new(), expected),
        None => predecessor_plan(http, order, predecessors).await?,
    };
    set_current_target(report, &mut expected);
    Ok((history, expected))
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

pub(super) fn publish_fills(
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
    fills: Vec<FillReport>,
) -> anyhow::Result<()> {
    for fill in fills {
        if state.has_fill(&fill) {
            continue;
        }
        emitter
            .try_send_execution_report(ExecutionReport::Fill(Box::new(fill.clone())))
            .context(FillDeliveryFailed)?;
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
    added.retain_new(report, fills, |fill| {
        let belongs = fill.venue_order_id == report.venue_order_id
            || (evidence.is_some()
                && state.is_superseded(fill.venue_order_id)
                && state.client_for(fill.venue_order_id) == report.client_order_id);
        belongs && !evidence.is_some_and(|e| e.seen.contains(&fill.trade_id))
    });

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
