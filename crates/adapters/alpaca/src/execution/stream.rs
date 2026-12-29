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

//! Private stream dispatch and connection-scoped REST recovery.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use anyhow::Context;
use futures_util::{
    FutureExt, StreamExt,
    future::BoxFuture,
    stream::{self, BoxStream, FuturesUnordered},
};
use jiff::Timestamp;
use nautilus_core::{DurationNanos, UnixNanos};
use nautilus_model::{
    enums::OrderStatus,
    events::AccountState,
    identifiers::{ClientOrderId, TradeId, VenueOrderId},
    orders::Order,
};
use nautilus_network::{RECONNECTED, backoff::ExponentialBackoff};
use rust_decimal::Decimal;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep_until},
};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    BrokerOrder, OrderState, PrivateMessage, RecoveryAttempt, StreamReceiver, StreamTask,
    TradeUpdate, apply_combo_row, combos, complete_combo, lock_state, now, orders, reconciliation,
    reconnect_fills::{LiveFillRetry, PendingFills, ReadStep, RecoveryStep},
    recovery_backoff, replacements, reports, retryable_recovery_error,
    updates::FillDeliveryFailed,
};

/// Rows already delivered on this stream while reconnect REST reads were outstanding.
#[derive(Default)]
struct StreamEvidence {
    orders: HashMap<VenueOrderId, ObservedOrder>,
    latest: UnixNanos,
    trades: HashSet<TradeId>,
}

struct ObservedOrder {
    time: UnixNanos,
    status: OrderStatus,
    quantity: Decimal,
}

impl StreamEvidence {
    fn observe(
        &mut self,
        update: &TradeUpdate,
        state: &OrderState,
        time: UnixNanos,
    ) -> anyhow::Result<()> {
        let row = &update.order;
        if !update.carries_fill_evidence()
            || !row.supported()
            || state.unresolved_group_child(row)?
        {
            return Ok(());
        }
        let venue = row.venue_id()?;
        if state
            .broker_order_client_id(row)?
            .is_some_and(|id| state.venue_for(id) != Some(venue))
        {
            // Replacement binding and predecessor fills use the order state's own evidence.
            return Ok(());
        }
        if update.is_fill() {
            self.trades
                .insert(reports::trade_id(venue, row.filled_qty)?);
        }
        let latest = ObservedOrder {
            time,
            status: orders::parse_order_status(&row.status)?,
            quantity: row.filled_qty,
        };
        if self.orders.get(&venue).is_none_or(|old| {
            latest.time >= old.time && latest.quantity >= old.quantity && !old.status.is_closed()
        }) {
            self.orders.insert(venue, latest);
        }
        Ok(())
    }

    fn covers(&self, row: &BrokerOrder) -> anyhow::Result<bool> {
        let Some(live) = self.orders.get(&row.venue_id()?) else {
            return Ok(false);
        };
        let row_ts = row.last_update_time()?;
        let same_status = live.status == orders::parse_order_status(&row.status)?;
        Ok(row.filled_qty < live.quantity
            || (row.filled_qty == live.quantity
                && (live.status.is_closed()
                    || row_ts < live.time
                    || (row_ts == live.time && same_status))))
    }
}

struct Snapshot {
    orders: reconciliation::Snapshot,
    account: AccountState,
    ticket: u64,
}

enum RecoveryRead {
    Start,
    Snapshot(anyhow::Result<Box<Snapshot>>),
    Fill(ReadStep),
}

enum RecoveryDecision {
    ComboFailure {
        client: ClientOrderId,
        resolved: CancellationToken,
        error: anyhow::Error,
    },
    Finish,
}

/// One scheduled or in-flight pass. Dropping it cancels its remaining reads.
struct Recovery<'a> {
    attempt: RecoveryAttempt,
    reads: BoxStream<'a, RecoveryRead>,
    snapshot: Option<Box<Snapshot>>,
    result: anyhow::Result<bool>,
    decision: Option<(usize, RecoveryDecision)>,
}

impl<'a> Recovery<'a> {
    fn scheduled(attempt: RecoveryAttempt) -> Self {
        Self {
            attempt,
            reads: stream::once(async move {
                sleep_until(attempt.deadline).await;
                RecoveryRead::Start
            })
            .boxed(),
            snapshot: None,
            result: Ok(true),
            decision: None,
        }
    }

    // Only frames already queued can delay this decision. Later arrivals cannot extend the wait.
    fn defer(&mut self, decision: RecoveryDecision, rx: &StreamReceiver) {
        self.decision = Some((rx.len(), decision));
    }

    fn take_decision(&mut self) -> Option<RecoveryDecision> {
        self.decision
            .take_if(|(remaining, _)| *remaining == 0)
            .map(|(_, decision)| decision)
    }

    fn record_error(&mut self, error: anyhow::Error) {
        if self
            .result
            .as_ref()
            .err()
            .is_none_or(retryable_recovery_error)
        {
            self.result = Err(error);
        }
    }

    fn advance(
        &mut self,
        task: &'a StreamTask,
        event: RecoveryRead,
        last_seen: UnixNanos,
        fills: &mut PendingFills,
        combos: &mut ComboReads<'a>,
    ) -> anyhow::Result<()> {
        match event {
            RecoveryRead::Start => {
                self.reads = if let Some(deadline) = fills.deadline {
                    fills
                        .reads(&task.http, &*lock_state(&task.state)?)
                        .take_until(sleep_until(deadline))
                        .map(RecoveryRead::Fill)
                        .boxed()
                } else {
                    stream::once(task.collect_snapshot(last_seen))
                        .map(RecoveryRead::Snapshot)
                        .boxed()
                };
            }
            RecoveryRead::Snapshot(result) => match result {
                Ok(snapshot) if snapshot.orders.complete => {
                    for row in snapshot.orders.orders.values().filter(|row| row.is_combo()) {
                        if let Err(e) = combos.apply(
                            task,
                            self.attempt.epoch,
                            ComboEvent::Snapshot(Box::new(row.clone())),
                        ) {
                            self.record_error(e);
                            break;
                        }
                    }
                    self.snapshot = Some(snapshot);
                }
                Ok(_) => self.result = Ok(false),
                Err(e) => self.record_error(e),
            },
            RecoveryRead::Fill((venue, step)) => {
                // A shared-account notional may be skipped only for its own failed read.
                if let Err(e) = &step
                    && !retryable_recovery_error(e)
                    && fills.discard_failed_notional(venue)
                {
                    log::warn!(
                        "Incomplete execution history for Alpaca notional order {venue}: {e:#}"
                    );
                    return Ok(());
                }
                let mut state = lock_state(&task.state)?;
                if let Err(e) =
                    step.and_then(|s| fills.apply_step(venue, s, &mut state, &task.emitter))
                {
                    self.record_error(
                        e.context(format!("Alpaca fill recovery failed for order {venue}")),
                    );
                }
            }
        }
        Ok(())
    }

    fn finish_fills(&mut self, fills: &mut PendingFills, deadline: Instant) {
        if Instant::now() >= deadline {
            fills.discard_unresolved_notionals();
        }
        // A stream fill can supersede a transient read failure, never a permanent error.
        if fills.is_empty() && self.result.as_ref().is_err_and(retryable_recovery_error) {
            self.result = Ok(true);
        }
    }

    fn finish(
        mut self,
        task: &StreamTask,
        fills: &mut PendingFills,
        backoff: &mut ExponentialBackoff,
    ) -> anyhow::Result<Option<Self>> {
        let mut state = lock_state(&task.state)?;
        if !task.session.is_current(self.attempt.epoch) {
            return Ok(None);
        }

        // A query can finish while we drain the last frames before readiness
        for query in std::mem::take(&mut state.query_fill_gaps).into_values() {
            fills.resume_query(&state, query);
        }

        if let Some(deadline) = fills.deadline {
            self.finish_fills(fills, deadline);
        } else if matches!(self.result, Ok(true)) && !fills.is_empty() {
            fills.start();
        }
        let mut attempt = self.attempt;
        let error = match self.result {
            Ok(true) if fills.is_empty() => {
                *fills = PendingFills::default();
                task.session.mark_ready(attempt.epoch);
                backoff.reset();
                return Ok(None);
            }
            Ok(_) if fills.deadline.is_some() => fills.incomplete(),
            Ok(_) => anyhow::anyhow!("Alpaca reconciliation evidence is incomplete"),
            Err(e) if retryable_recovery_error(&e) => e,
            Err(e) => return Err(e),
        };
        drop(state);
        attempt.schedule_retry(&error, backoff.next_duration(), Timestamp::now());
        if let Some(deadline) = fills.deadline {
            if Instant::now() >= deadline {
                return Err(error.context("Alpaca fill recovery timed out"));
            }
            attempt.deadline = attempt.deadline.min(deadline);
        }
        log::warn!(
            "Alpaca reconciliation for epoch {} will retry: {error:#}",
            attempt.epoch
        );
        Ok(Some(Recovery::scheduled(attempt)))
    }
}

enum ComboEvent {
    Update(Box<TradeUpdate>, UnixNanos),
    Snapshot(Box<BrokerOrder>),
}

struct PendingCombo {
    venue: VenueOrderId,
    stream_time: Option<UnixNanos>,
    required: bool,
    queued: VecDeque<ComboEvent>,
    cancel: DropGuard,
}

type ComboRead<'a> = BoxFuture<'a, Option<(ClientOrderId, anyhow::Result<bool>)>>;

#[derive(Default)]
struct ComboReads<'a> {
    pending: HashMap<ClientOrderId, PendingCombo>,
    reads: FuturesUnordered<ComboRead<'a>>,
    replay: VecDeque<ComboEvent>,
}

impl<'a> ComboReads<'a> {
    fn release(&mut self, client: ClientOrderId) {
        let pending = self.pending.remove(&client).expect("active combo read");
        self.replay.extend(pending.queued);
    }

    fn on_read(
        &mut self,
        client: ClientOrderId,
        result: anyhow::Result<bool>,
        recovery: Option<&mut Recovery>,
        rx: &StreamReceiver,
    ) {
        if let Err(e) = result {
            let pending = &self.pending[&client];
            if pending.required
                && let Some(pass) = recovery
            {
                if e.is::<combos::IncompleteFill>() || retryable_recovery_error(&e) {
                    let decision = RecoveryDecision::ComboFailure {
                        client,
                        resolved: pending.cancel.token().clone(),
                        error: e,
                    };
                    pass.defer(decision, rx);
                    return;
                }
                pass.record_error(e);
            } else {
                log::warn!("Alpaca combo fill recovery for {client} failed: {e:#}");
            }
        }
        self.release(client);
    }

    fn apply(&mut self, task: &'a StreamTask, epoch: u64, event: ComboEvent) -> anyhow::Result<()> {
        let (row, stream_time, fill) = match &event {
            ComboEvent::Update(update, ts) => (&update.order, Some(*ts), update.is_fill()),
            ComboEvent::Snapshot(row) => (row.as_ref(), None, row.status == "filled"),
        };
        let owner = || -> anyhow::Result<_> {
            Ok(lock_state(&task.state)?
                .combo_order(row)?
                .map(Order::client_order_id))
        };
        let client = if self.pending.is_empty() {
            None
        } else {
            owner()?
        };
        let existing = client.and_then(|id| self.pending.get_mut(&id));
        let required = stream_time.is_none();
        let ts = if let Some(pending) = existing {
            pending.required |= required;
            if !fill || row.venue_id()? != pending.venue || row.status != "filled" {
                pending.queued.push_back(event);
                return Ok(());
            }
            pending.stream_time.or(stream_time)
        } else {
            stream_time
        };
        if !fill && let ComboEvent::Update(update, _) = &event {
            lock_state(&task.state)?.handle(update, &task.emitter)?;
            return Ok(());
        }
        let current = move || task.session.is_current(epoch);
        match apply_combo_row(&task.state, &task.emitter, row, ts, current) {
            Ok(true) => {
                if let Some(id) = client
                    && self.pending.contains_key(&id)
                {
                    self.release(id);
                }
            }
            Ok(false) => {}
            Err(error) if error.is::<combos::IncompleteFill>() => {
                let id = owner()?.context("Missing Alpaca combo identity")?;
                if self.pending.contains_key(&id) {
                    return Ok(());
                }
                let venue = row.venue_id()?;
                let cancel = CancellationToken::new();
                self.pending.insert(
                    id,
                    PendingCombo {
                        venue,
                        stream_time,
                        required,
                        queued: VecDeque::new(),
                        cancel: cancel.clone().drop_guard(),
                    },
                );
                self.reads.push(
                    async move {
                        tokio::select! {
                            biased;
                            () = cancel.cancelled() => None,
                            result = complete_combo(&task.http, &task.state, &task.emitter, venue,
                                ts, current, error) => Some((id, result)),
                        }
                    }
                    .boxed(),
                );
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
}

impl StreamTask {
    async fn collect_snapshot(&self, last_seen: UnixNanos) -> anyhow::Result<Box<Snapshot>> {
        let ticket = self.accounts.begin();
        let start = last_seen.saturating_sub(DurationNanos::from_secs(1));
        let (orders, account) = tokio::try_join!(
            reconciliation::snapshot(&self.http, &self.state, Some(start), None, false),
            reports::account_state(&self.http, self.emitter.account_id(), self.account_type),
        )?;
        Ok(Box::new(Snapshot {
            orders,
            account,
            ticket,
        }))
    }

    fn apply_snapshot(
        &self,
        epoch: u64,
        collected: Snapshot,
        pending_fills: &mut PendingFills,
        seen: &StreamEvidence,
    ) -> anyhow::Result<bool> {
        let Snapshot {
            orders: mut snapshot,
            account,
            ticket,
        } = collected;
        let mut state = lock_state(&self.state)?;
        if !self.session.is_current(epoch) {
            return Ok(false);
        }
        snapshot.resolve_groups(&mut state, &self.emitter)?;
        if !snapshot.complete || !snapshot.replacements_complete(&state)? {
            return Ok(false);
        }
        replacements::bind_snapshot(&snapshot.orders, &mut state, &self.emitter)?;

        // Registration can finish while this snapshot is waiting for the order state lock
        for close in state.take_registered_closes() {
            pending_fills.open_gap(&mut state, &self.emitter, close)?;
        }

        let mut fills_by_order: HashMap<_, Vec<_>> = HashMap::new();
        for (activity, order) in snapshot.simple_fills() {
            let venue_id = order.venue_id()?;
            let client_id = state.client_for(venue_id);
            let fill = activity.to_report(self.emitter.account_id(), client_id, now())?;
            if seen.trades.contains(&fill.trade_id) || state.has_fill(&fill) {
                continue;
            }
            let target = if state.is_superseded(venue_id) {
                client_id
                    .and_then(|id| state.venue_for(id))
                    .unwrap_or(venue_id)
            } else {
                venue_id
            };
            fills_by_order.entry(target).or_default().push(fill);
        }

        let mut predecessors = BTreeMap::new();
        let hidden =
            replacements::hidden_orders(snapshot.orders.values(), |id| state.is_current_venue(id))?;
        for (id, order) in snapshot.orders {
            if !order.supported() {
                order.warn_unknown_quantity();
                continue;
            }
            if hidden.contains(&id) {
                predecessors.insert(id, order);
            } else {
                let venue = order.venue_id()?;
                let fills = fills_by_order.remove(&venue).unwrap_or_default();
                if let Some(report) = state.external_close_report(venue, &self.emitter)? {
                    state.publish_external_close(report, fills, &self.emitter)?;
                } else if seen.covers(&order)? {
                    pending_fills.apply_step(
                        venue,
                        RecoveryStep::Fills(fills, None),
                        &mut state,
                        &self.emitter,
                    )?;
                } else {
                    pending_fills.apply(&mut state, &self.emitter, order, fills)?;
                }
            }
        }
        for fill in fills_by_order.into_values().flatten() {
            state.remember_fill(&fill);
            self.emitter.send_fill_report(fill);
        }
        pending_fills.set_predecessors(predecessors);

        self.accounts.publish(ticket, account, &self.emitter)?;
        Ok(true)
    }

    pub(super) async fn run_session(
        &self,
        rx: &mut StreamReceiver,
        mut last_seen: UnixNanos,
        dirty: &mpsc::Sender<()>,
        settlement: &watch::Sender<u64>,
    ) -> anyhow::Result<()> {
        let mut epoch = self.session.socket.connection_epoch();
        let fill_gap_ready = lock_state(&self.state)?.fill_gap_ready.clone();
        let mut recovery: Option<Recovery> = None;
        let mut fills = PendingFills::default();
        let mut combos = ComboReads::default();
        let mut live_reads = FuturesUnordered::new();
        let mut backoff = recovery_backoff()?;
        let mut account_dirty = false;
        let mut seen = StreamEvidence::default();

        loop {
            if let Some(event) = combos.replay.pop_front() {
                if !self.session.is_current(epoch) {
                    continue;
                }
                let required = matches!(event, ComboEvent::Snapshot(_));
                if let Err(e) = combos.apply(self, epoch, event) {
                    if required && let Some(pass) = recovery.as_mut() {
                        pass.record_error(e);
                    } else {
                        log::warn!("Alpaca deferred combo update failed: {e:#}");
                    }
                }
                continue;
            }

            if let Some(pass) = &mut recovery
                && let Some(decision) = pass.take_decision()
            {
                if !self.session.is_current(epoch) {
                    recovery = None;
                    continue;
                }

                match decision {
                    RecoveryDecision::ComboFailure {
                        client,
                        resolved,
                        error,
                    } => {
                        // A matching stream fill finishes the lookup and cancels its token.
                        if !resolved.is_cancelled() {
                            combos.release(client);
                            pass.record_error(error);
                        }
                    }
                    RecoveryDecision::Finish => {
                        let pass = recovery.take().expect("active recovery");
                        recovery = pass.finish(self, &mut fills, &mut backoff)?;

                        if self.session.is_ready_for(epoch) {
                            log::info!("Reconciled Alpaca private stream for epoch {epoch}");
                            last_seen = last_seen.max(seen.latest);
                            settlement.send_replace(epoch);
                            seen = StreamEvidence::default();

                            if std::mem::take(&mut account_dirty) {
                                let _ = dirty.try_send(());
                            }
                        }
                    }
                }
                continue;
            }
            let draining = recovery
                .as_ref()
                .is_some_and(|pass| pass.decision.is_some());
            let can_poll = !draining
                && recovery.as_ref().is_some_and(|pass| {
                    pass.snapshot.is_none() || !combos.pending.values().any(|combo| combo.required)
                });
            let update = tokio::select! {
                biased;
                () = fill_gap_ready.notified(), if !draining => None,
                Some(result) = combos.reads.next(), if !draining && !combos.reads.is_empty() => {
                    if self.session.is_current(epoch) && let Some((client, result)) = result {
                        combos.on_read(client, result, recovery.as_mut(), rx);
                    }
                    continue;
                }
                Some(result) = live_reads.next(), if !draining && !live_reads.is_empty() => {
                    let Some((read, steps)) = result else {
                        continue;
                    };
                    let mut state = lock_state(&self.state)?;
                    if let Some(next) = LiveFillRetry::finish(read, steps, &mut fills,
                        &mut state, &self.emitter, |e| self.session.is_current(e))
                        && let Some(future) = next.read(&self.http, &mut fills, &state) {
                        live_reads.push(future);
                    }
                    continue;
                }
                event = async { recovery.as_mut().expect("active recovery").reads.next().await }, if can_poll => {
                    if !self.session.is_current(epoch) {
                        recovery = None;
                        continue;
                    }
                    let pass = recovery.as_mut().expect("active recovery");
                    if let Some(event) = event {
                        pass.advance(self, event, last_seen, &mut fills, &mut combos)?;
                    } else {
                        pass.defer(RecoveryDecision::Finish, rx);

                        // Apply recovered executions before newer queued fills for the same position
                        if pass.result.is_ok() && let Some(snapshot) = pass.snapshot.take() {
                            pass.result = self.apply_snapshot(epoch, *snapshot, &mut fills, &seen);
                        }
                    }
                    continue;
                }
                frame = rx.recv() => {
                    let (source, frame) = frame.context("Alpaca private WebSocket message stream closed")?;
                    if let Some((remaining, _)) = recovery.as_mut().and_then(|pass| pass.decision.as_mut()) {
                        *remaining -= 1;
                    }
                    if !self.session.is_current(source) || frame.is_control() {
                        continue;
                    }
                    if frame.as_text() == Some(RECONNECTED) {
                        if !self.session.is_ready_for(source) {
                            epoch = self.session.authenticate(rx, self.http.credentials()).await?;
                            lock_state(&self.state)?.startup.end_read();
                            combos = ComboReads::default();
                            live_reads.clear();
                            fills.deadline = None;
                            account_dirty = false;
                            seen = StreamEvidence::default();
                            backoff.reset();
                            recovery = Some(Recovery::scheduled(RecoveryAttempt::new(epoch)));
                        }
                        continue;
                    }
                    if source != epoch {
                        continue;
                    }
                    match serde_json::from_slice::<PrivateMessage>(frame.as_bytes()) {
                        Ok(PrivateMessage::TradeUpdates(update)) => Some(update),
                        Ok(_) => {
                            log::warn!("Unexpected Alpaca private WebSocket control message");
                            continue;
                        }
                        Err(e) => {
                            log::error!("Invalid Alpaca private WebSocket frame: {:?}", e.classify());
                            continue;
                        }
                    }
                }
            };

            // During reconnect the recovery pass owns all outstanding fill reads.
            let live = recovery.is_none();
            let start_read = |venue, pending: &mut PendingFills, state: &OrderState| {
                if live
                    && let Some(read) =
                        LiveFillRetry::new(venue, epoch)?.read(&self.http, pending, state)
                {
                    live_reads.push(read);
                }
                anyhow::Ok(())
            };

            let Some(update) = update else {
                if self.session.is_current(epoch) {
                    let mut state = lock_state(&self.state)?;

                    let gaps = state.take_fill_gaps(&reconciliation::StartupScope::All);
                    for row in gaps.into_iter().chain(state.take_registered_closes()) {
                        match fills.open_gap(&mut state, &self.emitter, row) {
                            Ok(Some(venue)) => start_read(venue, &mut fills, &state)?,
                            Ok(None) => {}
                            Err(e) => log::warn!("Invalid deferred Alpaca update: {e:#}"),
                        }
                    }
                    for query in std::mem::take(&mut state.query_fill_gaps).into_values() {
                        if let Some(venue) = fills.resume_query(&state, query) {
                            start_read(venue, &mut fills, &state)?;
                        }
                    }
                }
                continue;
            };

            if update.affects_account() {
                if self.session.is_ready_for(epoch) {
                    let _ = dirty.try_send(());
                } else {
                    account_dirty = true;
                }
            }
            let result = (|| {
                let timestamp = update.ts_event()?;
                if update.order.is_combo() {
                    combos.apply(self, epoch, ComboEvent::Update(update, timestamp))?;
                } else {
                    let mut state = lock_state(&self.state)?;
                    if let Some(venue) = fills.handle_stream(&mut state, &self.emitter, &update)? {
                        start_read(venue, &mut fills, &state)?;
                    } else if fills.deadline.is_some()
                        && fills.is_empty()
                        && let Some(pass) = &mut recovery
                    {
                        pass.reads = stream::empty().boxed();
                    }
                    if recovery.is_some() {
                        seen.observe(&update, &state, timestamp)?;
                    }
                }
                if recovery.is_some() {
                    seen.latest = seen.latest.max(timestamp);
                } else {
                    last_seen = last_seen.max(timestamp);
                }
                Ok::<_, anyhow::Error>(())
            })();
            if let Err(e) = result {
                if recovery.is_some() && e.is::<FillDeliveryFailed>() {
                    return Err(e);
                }
                log::error!("Invalid Alpaca trade update: {e:#}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::{execution::combo_tests::combo_emitter, http::AlpacaApiError};

    #[rstest]
    #[case::transient(503, true)]
    #[case::forbidden(403, false)]
    fn stream_fill_only_supersedes_transient_read_errors(
        #[case] status: u16,
        #[case] ready: bool,
        #[values(false, true)] external_notional: bool,
    ) {
        let mut fills = PendingFills::default();

        if external_notional {
            let (emitter, _events) = combo_emitter();
            let order = serde_json::from_value(json!({
                "id":"cash", "client_order_id":"manual", "symbol":"SPY", "asset_class":"us_equity",
                "type":"market", "side":"buy", "time_in_force":"day", "status":"filled",
                "notional":"100", "qty":null, "filled_qty":"0.2", "created_at":"2026-11-27T15:30:00Z",
            })).unwrap();
            fills
                .open_gap(&mut OrderState::default(), &emitter, order)
                .unwrap();
            assert!(!fills.is_empty());
            assert!(!fills.discard_failed_notional("tracked".into()));
        }
        let mut pass = Recovery::scheduled(RecoveryAttempt::new(1));
        let error = AlpacaApiError {
            status,
            code: None,
            rate_limit_reset: None,
            message: String::new(),
        };
        pass.record_error(error.into());
        pass.finish_fills(&mut fills, Instant::now());
        assert!(fills.is_empty());
        assert_eq!(pass.result.is_ok(), ready);
    }
}
