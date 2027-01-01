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

//! Order, fill and position evidence for startup and private-stream recovery.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry},
    sync::Mutex,
};

use anyhow::ensure;
use futures_util::{StreamExt, TryStreamExt, stream};
use nautilus_common::{cache::Cache, messages::ExecutionEvent};
use nautilus_core::UnixNanos;
use nautilus_live::{ExecutionEventEmitter, runner::AsyncRunner};
use nautilus_model::{
    enums::{OrderStatus, PositionSide},
    events::{OrderEventAny, OrderUpdated},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    instruments::InstrumentAny,
    orders::Order,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::Quantity,
};
use rust_decimal::Decimal;

use super::{
    AlpacaExecutionClient, combos, lock_state, now,
    orders::parse_order_status,
    reconnect_fills::{RecoveryStep, missing_quantities, predecessor_quantities, recovery_reads},
    replacements,
    reports::{self, BrokerOrder, FillActivity, FillProgress},
    updates::{OrderState, cached_fill_quantities},
};
use crate::{
    common::ALPACA,
    http::{AlpacaApiError, AlpacaHttpClient, is_http_error},
    option_spread,
    provider::instrument_id,
};

pub(super) const MAX_ORDER_LOOKUPS: usize = 8;

// Bound retention on read-only nodes with startup reconciliation disabled.
const MAX_PRE_READ_FILLS: usize = 4096;

/// Selects the venue before matching symbols from Alpaca's account-wide responses.
#[derive(Clone, Debug, Default)]
pub(super) enum StartupScope {
    #[default]
    All,
    Only(HashSet<&'static str>),
}

impl StartupScope {
    pub(super) fn new(instruments: &[InstrumentId]) -> Self {
        if instruments.is_empty() {
            return Self::All;
        }
        Self::Only(
            instruments
                .iter()
                .filter(|id| id.venue == *ALPACA)
                .map(|id| id.symbol.inner().as_str())
                .collect(),
        )
    }

    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Only(symbols) if symbols.is_empty())
    }

    pub(super) fn includes(&self, id: InstrumentId) -> bool {
        id.venue == *ALPACA && self.includes_symbol(id.symbol.as_str())
    }

    pub(super) fn includes_symbol(&self, symbol: &str) -> bool {
        match self {
            Self::All => true,
            Self::Only(symbols) => symbols.contains(symbol),
        }
    }
}

/// The stream can deliver a trade before the node drains its execution queue.
/// Keep its order row and fill together until the startup position read returns.
#[derive(Debug, Default)]
pub(super) struct StartupFills {
    pending: Option<Vec<(BrokerOrder, FillReport)>>,
    reading: bool,
    replacement_scope: Option<StartupScope>,
    // A rejected amendment leaves the original working without a successor
    replacements: Vec<(String, Option<BrokerOrder>)>,
    covered: HashMap<VenueOrderId, Quantity>,
    pub(super) predecessors: BTreeMap<String, BrokerOrder>,
}

impl StartupFills {
    pub(super) fn connected() -> Self {
        Self {
            pending: Some(Vec::new()),
            ..Self::default()
        }
    }

    pub(super) fn end_if_idle(&mut self) {
        if !self.reading {
            self.end_read();
        }
    }

    /// Discards the current read while retaining the last successful snapshot's coverage.
    pub(super) fn end_read(&mut self) {
        self.pending = None;
        self.predecessors.clear();
        self.replacements.clear();
        self.replacement_scope = None;
        self.reading = false;
    }

    pub(super) fn collects_replacements(&self, instrument: InstrumentId) -> bool {
        self.replacement_scope
            .as_ref()
            .is_some_and(|scope| scope.includes(instrument))
    }

    pub(super) fn record_replacement(&mut self, original: &str, successor: Option<&BrokerOrder>) {
        if self.replacement_scope.is_some() {
            self.replacements
                .push((original.to_owned(), successor.cloned()));
        }
    }

    pub(super) fn record(&mut self, order: &BrokerOrder, fill: &FillReport) {
        let Some(pending) = &mut self.pending else {
            return;
        };
        if !self.reading && pending.len() >= MAX_PRE_READ_FILLS {
            log::warn!("Alpaca startup read has not started, releasing pre-read fills");
            self.pending = None;
        } else if !pending
            .iter()
            .any(|(_, seen)| seen.trade_id == fill.trade_id)
        {
            pending.push((order.clone(), fill.clone()));
        }
    }

    pub(super) fn finish(&mut self, reports: &[OrderStatusReport]) -> anyhow::Result<()> {
        ensure!(
            self.reading,
            "Alpaca private session changed during startup"
        );
        // Closed orders already route late trades through reconciliation.
        self.covered = reports
            .iter()
            .filter(|r| !r.order_status.is_closed() && !r.filled_qty.is_zero())
            .map(|r| (r.venue_order_id, r.filled_qty))
            .collect();
        Ok(())
    }

    pub(super) fn as_report(&self, venue: VenueOrderId, order: &BrokerOrder) -> bool {
        self.reading
            || self
                .covered
                .get(&venue)
                .is_some_and(|qty| order.filled_qty <= qty.as_decimal())
    }
}

/// Ends collection even if the node cancels the read or a REST request fails.
pub(super) struct StartupRead<'a> {
    state: &'a Mutex<OrderState>,
}

impl<'a> StartupRead<'a> {
    pub(super) fn begin(
        state: &'a Mutex<OrderState>,
        replacement_scope: Option<StartupScope>,
    ) -> anyhow::Result<Self> {
        let mut state_guard = lock_state(state)?;
        let startup = &mut state_guard.startup;
        ensure!(!startup.reading, "Alpaca startup read already in progress");
        startup.pending.get_or_insert_default();
        startup.replacement_scope = replacement_scope;
        startup.reading = true;
        Ok(Self { state })
    }
}

impl Drop for StartupRead<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock() {
            state.startup.end_read();
        }
    }
}

impl AlpacaExecutionClient {
    /// `LiveNode` applies the snapshot before it drains any more queued execution events.
    pub(super) fn apply_startup_replacements(&self) -> anyhow::Result<()> {
        let updates: Vec<_> = {
            let mut state = self.order_state()?;
            let Some(scope) = state.startup.replacement_scope.take() else {
                return Ok(());
            };
            state
                .startup_updates
                .extract_if(.., |(_, update)| scope.includes(update.instrument_id))
                .collect()
        };

        // Engine dispatch can synchronously call back into the client
        for (i, &(previous, update)) in updates.iter().enumerate() {
            if let Err(e) = self.apply_startup_replacement(previous, update) {
                self.order_state()?
                    .startup_updates
                    .extend_from_slice(&updates[i..]);
                return Err(e);
            }
        }
        Ok(())
    }

    fn apply_startup_replacement(
        &self,
        previous: VenueOrderId,
        update: OrderUpdated,
    ) -> anyhow::Result<()> {
        let id = update.client_order_id;
        let venue = update
            .venue_order_id
            .expect("confirmed replacement has a venue ID");
        {
            let cache = self.core.cache();
            let order = cache.try_order_ref(&id)?;
            ensure!(
                cache
                    .client_id(&id)
                    .is_none_or(|client| *client == self.core.client_id)
                    && cache
                        .client_order_id(&venue)
                        .is_none_or(|owner| *owner == id)
                    && order.account_id() == update.account_id
                    && order.instrument_id() == update.instrument_id
                    && order.strategy_id() == update.strategy_id,
                "Alpaca replacement {previous} -> {venue} conflicts with cached order {id}"
            );
            if order.venue_order_id() != Some(previous) {
                // A retry can encounter a prefix that the engine already applied
                ensure!(
                    order.venue_order_ids().contains(&&venue),
                    "Alpaca replacement {previous} -> {venue} does not follow cached order {id}"
                );
                return Ok(());
            }
        }
        AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::Updated(update)));
        let cache = self.core.cache();
        let order = cache.try_order_ref(&id)?;
        ensure!(
            order.venue_order_id() == Some(venue) && order.quantity() == update.quantity,
            "Alpaca replacement {previous} -> {venue} was not applied to {id}"
        );
        Ok(())
    }
}

/// A successful account snapshot lists only open positions. Report covered absences
/// explicitly so bounded-history reconciliation can apply their closing executions.
pub(super) fn append_flat_positions(
    scope: &StartupScope,
    cache: &Cache,
    account_id: AccountId,
    orders: &[OrderStatusReport],
    fills: &[FillReport],
    positions: &mut Vec<PositionStatusReport>,
    ts_init: UnixNanos,
) -> anyhow::Result<()> {
    let mut missing = BTreeSet::new();
    for id in orders
        .iter()
        .map(|r| r.instrument_id)
        .chain(fills.iter().map(|r| r.instrument_id))
    {
        if option_spread::is_spread(id) {
            missing.extend(option_spread::legs(id)?.into_iter().map(|(leg, _)| leg));
        } else {
            missing.insert(id);
        }
    }

    for position in cache.positions_open_refs(Some(&ALPACA), None, None, Some(&account_id), None) {
        if matches!(
            cache.instrument(&position.instrument_id),
            Some(InstrumentAny::Equity(_) | InstrumentAny::OptionContract(_))
        ) {
            missing.insert(position.instrument_id);
        }
    }
    for report in positions.iter() {
        missing.remove(&report.instrument_id);
    }
    missing.retain(|id| scope.includes(*id));
    positions.extend(missing.into_iter().map(|id| {
        PositionStatusReport::new(
            account_id,
            id,
            PositionSide::Flat,
            Quantity::zero(0),
            ts_init,
            ts_init,
            None,
            None,
            None,
        )
    }));
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub(super) struct FillCoverage {
    pub(super) seen: HashSet<TradeId>,
    pub(super) by_venue: HashMap<VenueOrderId, Decimal>,
}

impl FillCoverage {
    pub(super) fn record(&mut self, fill: &FillReport) -> bool {
        self.add(
            fill.venue_order_id,
            fill.trade_id,
            fill.last_qty.as_decimal(),
        )
    }

    fn add(&mut self, venue: VenueOrderId, trade: TradeId, qty: Decimal) -> bool {
        if !self.seen.insert(trade) {
            return false;
        }
        *self.by_venue.entry(venue).or_default() += qty;
        true
    }

    /// Keeps distinct executions for the reported order in broker time order.
    pub(super) fn retain_new(
        &mut self,
        report: &OrderStatusReport,
        fills: &mut Vec<FillReport>,
        eligible: impl Fn(&FillReport) -> bool,
    ) {
        fills.retain_mut(|fill| {
            let new = eligible(fill)
                && fill.instrument_id == report.instrument_id
                && fill.account_id == report.account_id
                && Some(fill.order_side) == report.order_side
                && !fill.last_qty.is_zero()
                && self.record(fill);
            if new {
                fill.client_order_id = report.client_order_id;
            }
            new
        });
        fills.sort_unstable_by_key(|fill| (fill.ts_event, fill.trade_id));
    }

    fn include_cached(&mut self, cache: &Cache, report: &OrderStatusReport) -> anyhow::Result<()> {
        let Some(order) = report.client_order_id.and_then(|id| cache.order_ref(&id)) else {
            return Ok(());
        };
        ensure!(
            order.account_id().is_none_or(|id| id == report.account_id)
                && order.instrument_id() == report.instrument_id
                && Some(order.order_side()) == report.order_side,
            "Alpaca order {} conflicts with cached order {}",
            report.venue_order_id,
            order.client_order_id(),
        );
        self.seen.extend(order.trade_ids().into_iter().copied());
        self.by_venue.extend(cached_fill_quantities(&order));
        Ok(())
    }

    fn covered(&self, row: &BrokerOrder, history: &[&BrokerOrder]) -> anyhow::Result<Decimal> {
        let quantity = |id| self.by_venue.get(&id).copied().unwrap_or_default();
        let mut covered = quantity(row.venue_id()?);

        for previous in history {
            covered += quantity(previous.venue_id()?);
        }

        // A cached execution can cover an older UUID absent from the bounded order snapshot
        if let Some(id) = history.first().copied().unwrap_or(row).replaces.as_deref() {
            covered += quantity(VenueOrderId::new_checked(id)?);
        }
        Ok(covered)
    }

    // The engine can match a late trade to a pending cancel's position correction
    // only under the current UUID. Earlier executions must reach it at startup.
    fn check_predecessors(
        &self,
        row: &BrokerOrder,
        client: ClientOrderId,
        history: &[&BrokerOrder],
    ) -> anyhow::Result<()> {
        let mut expected = predecessor_quantities(history.iter().copied())?;
        let oldest = history.first().copied().unwrap_or(row);
        if let Some(id) = &oldest.replaces {
            // The first available total can include cached fills on the missing UUID.
            let missing = oldest.filled_qty - self.covered(oldest, &[])?;
            ensure!(
                missing <= Decimal::ZERO,
                "Alpaca pending cancel {client} (current {}): cannot verify predecessor {id}, \
                 missing {missing} through {}",
                row.id,
                oldest.id,
            );
            expected.remove(&oldest.venue_id()?);
        }

        if let Some((id, missing)) = missing_quantities(&expected, &self.by_venue).first_key_value()
        {
            anyhow::bail!(
                "Alpaca pending cancel {client} (current {}): predecessor {id} missing {missing}",
                row.id,
            );
        }
        Ok(())
    }
}

pub(super) enum FillScope {
    Snapshot,
    LateCompletions,
}

pub(super) fn is_partially_filled_close(report: &OrderStatusReport) -> bool {
    matches!(
        report.order_status,
        OrderStatus::Canceled | OrderStatus::Expired
    ) && !report.filled_qty.is_zero()
}

#[derive(Default)]
pub(super) struct Snapshot {
    pub(super) scope: StartupScope,
    pub(super) orders: BTreeMap<String, BrokerOrder>,
    probed_orders: HashMap<ClientOrderId, String>,
    activities: Vec<FillActivity>,
    fill_progress: HashMap<String, FillProgress>,
    fills: Vec<FillReport>,
    stream_filled: BTreeSet<VenueOrderId>,
    queried_fills: BTreeSet<VenueOrderId>,
    pub(super) complete: bool,
}

/// Keeps the most advanced row for a broker UUID across independent reads.
fn merge_order(
    orders: &mut BTreeMap<String, BrokerOrder>,
    mut row: BrokerOrder,
) -> anyhow::Result<()> {
    let current = match orders.entry(row.id.clone()) {
        Entry::Vacant(entry) => {
            entry.insert(row);
            return Ok(());
        }
        Entry::Occupied(entry) => entry.into_mut(),
    };

    // A flat combo parent has no legs to compare with the nested response
    let flat_combo =
        current.is_combo() && row.is_combo() && (current.legs.is_none() || row.legs.is_none());
    ensure!(
        flat_combo || current.same_product_and_side(&row),
        "Alpaca order {} changed product or side",
        row.id
    );

    // A pending replace can already name a successor when the original fills
    let priority = |order: &BrokerOrder| {
        anyhow::Ok((
            parse_order_status(&order.status)?.is_closed(),
            order.filled_qty,
            order.last_update_time()?,
            order.confirmed_predecessor().is_some(),
        ))
    };

    if priority(&row)? > priority(current)? {
        std::mem::swap(current, &mut row);
    }

    if current.legs.is_none() {
        current.legs = row.legs;
    }
    Ok(())
}

pub(super) async fn snapshot(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    start: Option<UnixNanos>,
    startup_scope: Option<StartupScope>,
    nested: bool,
) -> anyhow::Result<Snapshot> {
    let startup = startup_scope.is_some();
    let scope = startup_scope.unwrap_or_default();
    let (recent, open, mut activities) = tokio::try_join!(
        async {
            if nested && start.is_none() {
                reports::nested_account_orders(http, false, false).await
            } else {
                reports::orders(http, None, false, start, None).await
            }
        },
        async {
            if startup && start.is_some() {
                if nested {
                    reports::nested_account_orders(http, true, false).await
                } else {
                    reports::orders(http, None, true, None, None).await
                }
            } else {
                Ok(Vec::new())
            }
        },
        reports::fills(http, None, start, None),
    )?;

    // Combo parents have no symbol, but their leg IDs identify selected contract fills
    let include_order = |row: &BrokerOrder| scope.includes_symbol(&row.symbol) || row.is_combo();
    let recent = recent.into_iter().filter(include_order);
    let open = open.into_iter().filter(include_order);
    activities.retain(|activity| scope.includes_symbol(&activity.symbol));

    let mut orders = BTreeMap::new();

    for row in open.chain(recent) {
        merge_order(&mut orders, row)?;
    }

    if nested {
        // Restore the flat view of bracket and OCO children in the ordinary order report
        let children: Vec<_> = orders
            .values()
            .filter(|order| !order.is_combo())
            .flat_map(|order| order.legs.iter().flatten())
            .cloned()
            .collect();

        for child in children {
            merge_order(&mut orders, child)?;
        }
    }

    // Closed predecessors found during connection also back fills outside the order window
    if startup {
        let predecessors = std::mem::take(&mut lock_state(state)?.startup.predecessors);

        for row in predecessors.into_values() {
            if include_order(&row) {
                merge_order(&mut orders, row)?;
            }
        }
    }

    let (active, node_startup) = {
        let state = lock_state(state)?;
        let active: HashSet<_> = state
            .active_orders()
            .into_iter()
            .filter(|(client, _)| scope.includes(state.tracked_instrument(*client)))
            .filter_map(|(client, venue)| {
                if let Some(root) = state.pending_group_root(client) {
                    Some((root, state.venue_for(root)))
                } else {
                    venue
                        .is_none_or(|id| {
                            orders.get(id.as_str()).is_none_or(|order| {
                                order.replaced_by.is_some() || order.status == "replaced"
                            })
                        })
                        .then_some((client, venue))
                }
            })
            .collect();
        (active, startup && state.startup.replacement_scope.is_some())
    };
    let known = Some((&orders, node_startup));
    let active: Vec<_> = stream::iter(active)
        .map(|(client_id, venue_id)| async move {
            let chain = replacements::lookup(http, Some(client_id), venue_id, known).await?;
            anyhow::Ok(chain.map(|chain| (client_id, chain)))
        })
        .buffer_unordered(MAX_ORDER_LOOKUPS)
        .try_collect()
        .await?;
    let mut probed_orders = HashMap::new();
    let mut complete = true;

    for (client_id, chain) in active.into_iter().flatten() {
        let order = chain.current;
        let replaced = !chain.previous.is_empty();

        // Reconnect retries the snapshot while the stream can still confirm the successor
        if !startup
            && replaced
            && order.supported()
            && matches!(
                order.status.as_str(),
                "accepted" | "pending_new" | "pending_replace"
            )
        {
            complete = false;
            continue;
        }

        // Resolve a tracked order's direct proposal with the final private updates
        let proposal = node_startup
            && order.is_replacement_proposal()
            && matches!(chain.previous.as_slice(), [parent] if parent.awaiting_replacement()
                || (parent.status == "replaced" && order.status != "rejected"));
        if order.is_simple() && !proposal {
            ensure!(
                order.status != "replaced"
                    && (!replaced || order.confirmed_predecessor().is_some()),
                "Alpaca replacement {} on {} is unconfirmed for {client_id}",
                order.id,
                instrument_id(&order.symbol)?
            );
        }
        probed_orders.insert(client_id, order.id.clone());

        if !order.is_combo() {
            for previous in chain.previous {
                merge_order(&mut orders, previous)?;
            }

            for leg in order.legs.iter().flatten() {
                merge_order(&mut orders, leg.clone())?;
            }
        }
        merge_order(&mut orders, order)?;
    }

    let nested = nested_combo_leg_ids(&orders);
    let mut missing = HashSet::new();
    let mut fill_progress = HashMap::new();

    for activity in &activities {
        let id = activity.order_id.as_str();
        let order = orders.get(id);

        if order.is_none() {
            if nested.contains(id) {
                continue;
            }
            missing.insert(VenueOrderId::new_checked(id)?);
        }

        // In a bounded snapshot, even a matching cumulative total identifies an order
        // whose earlier executions may predate the window.
        if startup && (start.is_some() || order.is_none_or(|row| activity.cum_qty > row.filled_qty))
        {
            record_progress(&mut fill_progress, id, activity.progress());
        }
    }

    let recovered: Vec<_> = stream::iter(missing)
        .map(|id| async move {
            match reports::exact_order(http, id).await {
                Ok(order) => Ok(Some(order)),
                Err(e)
                    if e.downcast_ref::<AlpacaApiError>()
                        .is_some_and(|e| e.status == 404) =>
                {
                    log::warn!("Alpaca fill references missing order {id}");
                    Ok(None)
                }
                Err(e) => Err(e),
            }
        })
        .buffer_unordered(MAX_ORDER_LOOKUPS)
        .try_collect()
        .await?;
    complete &= recovered.iter().all(Option::is_some);

    for order in recovered.into_iter().flatten() {
        orders.insert(order.id.clone(), order);
    }

    Ok(Snapshot {
        scope,
        orders,
        probed_orders,
        activities,
        fill_progress,
        complete,
        ..Default::default()
    })
}

fn nested_combo_leg_ids(orders: &BTreeMap<String, BrokerOrder>) -> HashSet<&str> {
    orders
        .values()
        .filter(|order| order.is_combo())
        .flat_map(|order| order.legs.iter().flatten().map(|leg| leg.id.as_str()))
        .collect()
}

fn record_progress(latest: &mut HashMap<String, FillProgress>, id: &str, progress: FillProgress) {
    latest
        .entry(id.to_owned())
        .and_modify(|current| *current = (*current).max(progress))
        .or_insert(progress);
}

impl Snapshot {
    pub(super) fn replacements_complete(&self, state: &OrderState) -> anyhow::Result<bool> {
        self.check_working_orders(state, None)
    }

    // Check the orders which would otherwise disappear from the startup report.
    fn check_working_orders(
        &self,
        state: &OrderState,
        startup: Option<(&Cache, &HashSet<String>)>,
    ) -> anyhow::Result<bool> {
        let mut complete = true;
        for row in self.orders.values() {
            // A confirmed order can return to pending_new when routed to another session
            let (id, reason) = if row.is_replacement_proposal()
                && row.status != "rejected"
                && !state.is_current_venue(row.venue_id()?)
                && let Some(id) = &row.replaces
            {
                // A working original must actually survive order selection.
                if let Some(parent) = self.orders.get(id)
                    && parent.status != "replaced"
                    && (startup.is_none_or(|(_, hidden)| !hidden.contains(id))
                        || parse_order_status(&parent.status)?.is_closed())
                {
                    continue;
                }
                complete = false;
                (id, "unconfirmed replacement")
            } else if startup.is_some() && row.unknown_notional_quantity() {
                (&row.id, "unknown share quantity")
            } else {
                continue;
            };
            let Some((cache, _)) = startup else {
                return Ok(false);
            };
            // A submitted order may only be identifiable by the original client ID.
            let original = self.orders.get(id).unwrap_or(row);
            let instrument = instrument_id(&row.symbol)?;
            let venue = VenueOrderId::new_checked(id)?;
            let tracked = state
                .broker_order_client_id(original)?
                .and_then(|id| state.working_order(id, venue))
                .is_some();
            ensure!(
                (!tracked && cache.external_order_claim(&instrument).is_none())
                    || parse_order_status(&row.status)?.is_closed(),
                "Cannot restore Alpaca order {} on {instrument} ({}): {reason}",
                row.id,
                row.status
            );
        }
        Ok(complete)
    }

    /// Projects newer executions onto the report while retaining the broker's order terms.
    fn order_report(
        &self,
        row: &BrokerOrder,
        state: &OrderState,
        account: AccountId,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let Some(mut report) = state.order_report(row, account, None, ts_init)? else {
            return Ok(None);
        };

        if let Some(progress) = self.fill_progress.get(&row.id)
            && progress.cum_qty > row.filled_qty
            && row.qty.is_some()
            && row.supported()
        {
            ensure!(
                progress.cum_qty <= report.quantity.as_decimal(),
                "Alpaca order {} cumulative fill {} exceeds quantity {}",
                row.id,
                progress.cum_qty,
                report.quantity,
            );
            report.filled_qty = reports::quantity(progress.cum_qty)?;
            report.ts_last = report.ts_last.max(progress.ts_event);
            report.avg_px = None;

            if matches!(
                report.order_status,
                OrderStatus::Submitted | OrderStatus::Accepted | OrderStatus::PartiallyFilled
            ) || (row.awaiting_replacement() && report.filled_qty == report.quantity)
            {
                report.order_status = if report.filled_qty == report.quantity {
                    OrderStatus::Filled
                } else {
                    OrderStatus::PartiallyFilled
                };
            }
        }
        Ok(Some(report))
    }

    /// Retry once if a new execution or a closing combo crosses the position read.
    pub(super) async fn positions_and_open_parents(
        &mut self,
        read: &StartupRead<'_>,
        client: &AlpacaExecutionClient,
        claimed_legs: &HashSet<String>,
    ) -> anyhow::Result<(Vec<reports::Position>, Vec<BrokerOrder>, UnixNanos)> {
        let claimed_parent = |order: &BrokerOrder| {
            order.is_working_combo()
                && match self.scope {
                    StartupScope::All => order
                        .legs
                        .iter()
                        .flatten()
                        .any(|leg| claimed_legs.contains(&leg.symbol)),
                    // Distinct spreads can share a leg or have opposite orientations
                    StartupScope::Only(_) => combos::claimed_parent(order, &client.core.cache())
                        .is_some_and(|claim| self.scope.includes(claim.instrument)),
                }
        };
        let mut previous = if claimed_legs.is_empty() {
            HashSet::new()
        } else {
            self.orders
                .values()
                .filter(|order| claimed_parent(order))
                .map(|order| order.id.clone())
                .collect()
        };
        let mut before = lock_state(read.state)?
            .startup
            .pending
            .as_ref()
            .map_or(0, Vec::len);
        for _ in 0..2 {
            let positions = reports::positions(&client.http).await?;
            // Alpaca supplies no position timestamp. Capture this read before any parent lookup.
            let positions_at = now();
            let mut parents = if claimed_legs.is_empty() {
                Vec::new()
            } else {
                reports::nested_account_orders(&client.http, true, true).await?
            };
            parents.retain(claimed_parent);
            let current = parents.iter().map(|order| order.id.clone()).collect();
            let mut state = lock_state(read.state)?;
            let startup = &mut state.startup;
            let Some(pending) = startup.pending.as_ref() else {
                anyhow::bail!("Alpaca private session changed during startup");
            };
            // An execution already in the earlier activity read predates this position read.
            let changed = pending[before..].iter().any(|(row, fill)| {
                self.scope.includes(fill.instrument_id)
                    && !self
                        .fills
                        .iter()
                        .any(|known| known.trade_id == fill.trade_id)
                    && !self
                        .activities
                        .iter()
                        .any(|a| a.order_id == row.id && a.cum_qty == row.filled_qty)
            });
            if !changed && previous.is_subset(&current) {
                // Seal both sides under the same lock used by private-stream dispatch.
                let pending = startup.pending.take().unwrap_or_default();
                self.merge_stream_fills(pending, &state)?;
                return Ok((positions, parents, positions_at));
            }
            previous = current;
            before = pending.len();
        }
        anyhow::bail!("Alpaca executions changed during both startup position reads")
    }

    pub(super) fn resolve_groups(
        &mut self,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        for (root, known_venue) in state.pending_group_roots(None) {
            if !self.scope.includes(state.tracked_instrument(root)) {
                continue;
            }
            let Some(venue) = self.probed_orders.get(&root) else {
                // A missing parent with a cached broker ID cannot establish its children's absence.
                self.complete &= known_venue.is_none();
                continue;
            };
            if let Err(e) = state.bind_group(root, &self.orders[venue]) {
                self.complete = false;
                log::warn!("Cannot resolve Alpaca group {root}: {e:#}");
            }
        }
        state.replay_group_updates_in(emitter, &self.scope);

        // Either the deferred update or the nested lookup can have the newer child status
        for row in state.take_fill_gaps(&self.scope) {
            merge_order(&mut self.orders, row)?;
        }

        // Fills are joined to these rows by venue ID, so removing an unbound
        // row also withholds its executions from this snapshot.
        if state.has_pending_groups() {
            let mut unbound = Vec::new();
            for (id, order) in &self.orders {
                if state.unresolved_group_child(order)? {
                    unbound.push(id.clone());
                }
            }
            self.complete &= unbound.is_empty();
            for id in unbound {
                self.orders.remove(&id);
            }
        }
        Ok(())
    }

    fn fill_orders(&self) -> impl Iterator<Item = (&FillActivity, Option<&BrokerOrder>)> {
        self.activities
            .iter()
            .map(|activity| (activity, self.orders.get(&activity.order_id)))
    }

    pub(super) fn simple_fills(&self) -> impl Iterator<Item = (&FillActivity, &BrokerOrder)> {
        self.fill_orders().filter_map(|(activity, order)| {
            let order = order.filter(|row| row.supported())?;
            Some((activity, order))
        })
    }

    fn merge_stream_fills(
        &mut self,
        pending: Vec<(BrokerOrder, FillReport)>,
        state: &OrderState,
    ) -> anyhow::Result<()> {
        for (row, fill) in pending {
            if !self.scope.includes(fill.instrument_id) {
                continue;
            }

            // A final stream fill can confirm a REST row with the same cumulative quantity
            if row.status == "filled" {
                self.stream_filled.insert(fill.venue_order_id);
            }

            // A predecessor's execution can carry a stale, still-working order row
            if !state.is_superseded(fill.venue_order_id) || self.orders.contains_key(&row.id) {
                merge_order(&mut self.orders, row)?;
            }

            self.fills.push(fill);
        }
        Ok(())
    }

    fn check_fills(
        &self,
        row: &BrokerOrder,
        report: &OrderStatusReport,
        state: &OrderState,
        start: Option<UnixNanos>,
    ) -> bool {
        let bound = report.client_order_id.and_then(|id| state.venue_for(id));

        // Startup can discover a replacement before the engine claims the order
        let recoverable = row.supports_fill_recovery(bound) || row.supports_replacement_history();
        if report.filled_qty.is_zero() || !recoverable {
            return false;
        }

        // A working row completed by activities still needs its earlier executions
        !report.order_status.is_closed()
            || report.filled_qty.as_decimal() > row.filled_qty
            || report.client_order_id.is_some_and(|id| {
                bound == Some(report.venue_order_id)
                    && state.working_order(id, report.venue_order_id).is_some()
            })
            || (row.replaces.is_some() && is_partially_filled_close(report))
            || start.is_some_and(|start| report.ts_accepted >= start)
            || self.check_old_order_fills(row, report, start)
    }

    fn check_old_order_fills(
        &self,
        row: &BrokerOrder,
        report: &OrderStatusReport,
        start: Option<UnixNanos>,
    ) -> bool {
        let Some(start) = start else {
            return false;
        };

        if report.ts_accepted >= start || row.is_notional() {
            return false;
        }

        // A standalone order can close before startup with only its last fill in the window.
        if row.is_simple() && row.replaces.is_none() && self.fill_progress.contains_key(&row.id) {
            return report.order_status == OrderStatus::Filled || is_partially_filled_close(report);
        }

        // Alpaca carries predecessor executions into the replacement's cumulative quantity
        let replacement = row.supports_replacement_history();
        let cutoff = if replacement { start } else { report.ts_init };
        report.order_status == OrderStatus::Filled
            && (row.is_simple() || replacement)
            && (self.stream_filled.contains(&report.venue_order_id)
                || row.fill_timestamp().is_ok_and(|ts| ts >= cutoff))
    }

    pub(super) async fn prepare_startup_orders(
        &mut self,
        read: &StartupRead<'_>,
        http: &AlpacaHttpClient,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        {
            let mut state = lock_state(read.state)?;
            ensure!(
                state.startup.reading,
                "Alpaca private session changed during startup"
            );
            self.resolve_groups(&mut state, emitter)?;
            let pending = std::mem::take(state.startup.pending.get_or_insert_default());
            self.merge_stream_fills(pending, &state)?;
            self.merge_tracked_replacements(&state)?;
        }
        self.complete &= replacements::complete_history(http, read.state, &mut self.orders).await?;
        let mut state = lock_state(read.state)?;
        ensure!(
            state.startup.reading,
            "Alpaca private session changed during startup"
        );
        replacements::bind_snapshot(&self.orders, &mut state, emitter)
    }

    pub(super) async fn recover_startup_fills(
        &mut self,
        client: &AlpacaExecutionClient,
        start: Option<UnixNanos>,
        ts_init: UnixNanos,
        scope: FillScope,
    ) -> anyhow::Result<()> {
        if matches!(scope, FillScope::LateCompletions)
            && (start.is_none() || self.stream_filled.is_empty())
        {
            return Ok(());
        }
        let mut known = FillCoverage::default();
        let mut targets = Vec::new();
        {
            let state = client.order_state()?;
            let cache = client.core.cache();

            // After positions, only a final stream fill can make a new order eligible
            let rows: &mut dyn Iterator<Item = &BrokerOrder> = match scope {
                FillScope::Snapshot => &mut self.orders.values(),
                FillScope::LateCompletions => &mut self
                    .stream_filled
                    .difference(&self.queried_fills)
                    .filter_map(|id| self.orders.get(id.as_str())),
            };

            let hidden =
                replacements::hidden_orders(self.orders.values(), |id| state.is_current_venue(id))?;
            for row in rows.filter(|row| {
                row.supported()
                    && !hidden.contains(&row.id)
                    && (!row.filled_qty.is_zero() || self.fill_progress.contains_key(&row.id))
            }) {
                let Some(report) =
                    self.order_report(row, &state, client.core.account_id, ts_init)?
                else {
                    continue;
                };
                let check = match scope {
                    FillScope::Snapshot => self.check_fills(row, &report, &state, start),
                    FillScope::LateCompletions => self.check_old_order_fills(row, &report, start),
                };

                if check {
                    known.include_cached(&cache, &report)?;
                    targets.push((row, report));
                }
            }
        }

        if targets.is_empty() {
            return Ok(());
        }

        for (activity, row) in self.simple_fills() {
            let venue = row.venue_id()?;
            known.add(
                venue,
                reports::trade_id(venue, activity.cum_qty)?,
                activity.qty,
            );
        }

        for fill in &self.fills {
            known.record(fill);
        }

        let orders = &self.orders;
        let mut gaps = Vec::new();

        for (row, report) in targets {
            let history = replacements::confirmed_history(row, orders)?;

            if known.covered(row, &history)? >= report.filled_qty.as_decimal() {
                continue;
            }

            // Avoid retrying an unavailable predecessor in the same startup pass
            if !self.complete && history.first().copied().unwrap_or(row).replaces.is_some() {
                continue;
            }
            self.queried_fills.insert(report.venue_order_id);
            gaps.push((row, report));
        }

        let quantities = &known.by_venue;
        let http = &client.http;
        let results = stream::iter(gaps)
            .map(|(row, report)| async move {
                recovery_reads(http, row, report, None, orders, Some(quantities))
                    .await
                    .collect::<Vec<_>>()
                    .await
            })
            .buffered(MAX_ORDER_LOOKUPS)
            .collect::<Vec<_>>()
            .await;

        for (venue, result) in results.into_iter().flatten() {
            match result {
                Ok(RecoveryStep::Plan(history, _)) => {
                    for row in history {
                        self.orders.insert(row.id.clone(), row);
                    }
                }
                Ok(RecoveryStep::Fills(fills, latest)) => {
                    if let Some(progress) = latest {
                        record_progress(&mut self.fill_progress, venue.as_str(), progress);
                    }
                    self.fills.extend(fills);
                }
                Err(e) if is_http_error(&e) => {
                    log::warn!("Cannot recover Alpaca fills for order {venue}: {e:#}");
                    self.complete = false;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn append_replacement_history(
        &self,
        row: &BrokerOrder,
        report: &mut OrderStatusReport,
        state: &mut OrderState,
        cache: &Cache,
        without_fills: &mut HashSet<VenueOrderId>,
        orders: &mut Vec<OrderStatusReport>,
    ) -> anyhow::Result<()> {
        let Some(client) = report.client_order_id else {
            return Ok(());
        };

        if !row.supports_replacement_history()
            || (report.order_status.is_closed() && report.filled_qty.is_zero())
        {
            return Ok(());
        }

        let cached = cache.order_ref(&client);
        if cached.is_some() && !is_partially_filled_close(report) {
            return Ok(());
        }

        let cached_ids = cached
            .as_ref()
            .map(|order| (order.venue_order_id(), order.venue_order_ids()));
        for previous in replacements::confirmed_history(row, &self.orders)? {
            let mut prior = previous.to_report(report.account_id, Some(client), report.ts_init)?;
            let venue = prior.venue_order_id;
            // The verified successor can be newer than the open-orders read
            if previous.awaiting_replacement() {
                prior.order_status = OrderStatus::Canceled;
            }
            ensure!(
                prior.order_status.is_closed()
                    && cache
                        .client_order_id(&venue)
                        .is_none_or(|id| cached.is_some() && *id == client),
                "Unconfirmed Alpaca predecessor {venue}",
            );
            if let Some((current, ids)) = &cached_ids {
                // The engine ignores a prior close only once it knows the UUID was
                // replaced. LiveNode applies queued updates before reconciliation.
                let replaced = *current != Some(venue) && ids.contains(&&venue);
                let pending = state.startup.collects_replacements(report.instrument_id)
                    && state
                        .startup_updates
                        .iter()
                        .any(|(id, update)| *id == venue && update.client_order_id == client);
                if !replaced && !pending {
                    continue;
                }
                without_fills.insert(venue);
            } else {
                // External orders use the full verified UUID history, oldest first.
                report.ts_accepted = report.ts_accepted.min(prior.ts_accepted);
                state.bind_predecessor(venue, client);
            }
            orders.push(prior);
        }
        Ok(())
    }

    // The stream can confirm A -> B -> C while REST still lists B as a proposal.
    fn link_successor(original: &mut BrokerOrder, next: &str) -> anyhow::Result<()> {
        if original.replaced_by.is_none() && !parse_order_status(&original.status)?.is_closed() {
            original.replaced_by = Some(next.to_owned());
            original.status = "replaced".into();
        }
        Ok(())
    }

    fn merge_tracked_replacements(&mut self, state: &OrderState) -> anyhow::Result<()> {
        for (previous, update) in &state.startup_updates {
            if state.startup.collects_replacements(update.instrument_id)
                && let Some(row) = self.orders.get_mut(previous.as_str())
                && let Some(next) = update.venue_order_id
            {
                Self::link_successor(row, next.as_str())?;
            }
        }
        Ok(())
    }

    // Resolve amendments before selecting the working UUID and grouping its executions
    fn resolve_external_replacements(&mut self, startup: &mut StartupFills) -> anyhow::Result<()> {
        for row in self
            .orders
            .values()
            .filter(|row| row.awaiting_replacement())
        {
            if let Some(next) = row.replaced_by.as_ref().and_then(|id| self.orders.get(id))
                && next.status == "rejected"
                && row.links_to(next)
            {
                startup.record_replacement(&row.id, None);
            }
        }

        for (id, successor) in startup.replacements.drain(..) {
            if let Some(next) = successor {
                if let Some(original) = self.orders.get_mut(&id) {
                    if original.replaced_by.is_some() && !original.links_to(&next) {
                        continue;
                    }
                    Self::link_successor(original, &next.id)?;
                    if original.replaced_by.is_none() {
                        continue;
                    }
                } else if !self.orders.get(&next.id).is_some_and(|row| {
                    row.is_replacement_proposal() && row.replaces.as_ref() == Some(&id)
                }) {
                    // The original can predate the window, but the proposal must be in scope.
                    continue;
                }
                merge_order(&mut self.orders, next)?;
            } else if let Some(original) = self
                .orders
                .get_mut(&id)
                .filter(|row| row.awaiting_replacement())
            {
                original.replaced_by = None;
                original.status = if original.filled_qty.is_zero() {
                    "new"
                } else {
                    "partially_filled"
                }
                .into();
            }
        }
        Ok(())
    }

    pub(super) fn mass_reports(
        &mut self,
        state: &mut OrderState,
        cache: &Cache,
        emitter: &ExecutionEventEmitter,
        start: Option<UnixNanos>,
        ts_init: UnixNanos,
        is_node_startup: bool,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<FillReport>)> {
        let account_id = emitter.account_id();
        let mut known = FillCoverage::default();
        let mut orders = Vec::new();
        let mut predecessors_without_fills = HashSet::new();
        let mut fills = Vec::new();
        let mut checked = Vec::new();
        let mut omitted_notional_fills = false;

        if is_node_startup {
            self.merge_tracked_replacements(state)?;
            self.resolve_external_replacements(&mut state.startup)?;
        }
        let hidden =
            replacements::hidden_orders(self.orders.values(), |id| state.is_current_venue(id))?;
        self.complete &=
            self.check_working_orders(state, is_node_startup.then_some((cache, &hidden)))?;
        for order in self.orders.values() {
            if order.unknown_notional_quantity() && !order.filled_qty.is_zero() {
                omitted_notional_fills = true;
            }

            if order.is_combo() {
                let Some(local) = state.combo_order(order)? else {
                    continue;
                };

                if !self.scope.includes(local.instrument_id()) {
                    continue;
                }

                if order.status == "filled" {
                    let fill = combos::parent_fill(order, local, account_id, ts_init)?;
                    if start.is_none_or(|start| fill.ts_event >= start) {
                        fills.push(fill);
                    }
                }
            }
            if hidden.contains(&order.id) {
                continue;
            }

            if let Some(mut report) = self.order_report(order, state, account_id, ts_init)? {
                if is_node_startup && let Some(id) = report.client_order_id {
                    if !cache.order_exists(&id) {
                        state.prepare_external_import(order, &mut report);
                    } else if report.order_status == OrderStatus::PendingUpdate
                        && state.pending_replacement(id).is_none()
                    {
                        // A restored order can have an amendment without a local command
                        state.hold_external_replacement(&report);
                    }
                }
                Self::ensure_working_order_instrument(cache, &report, is_node_startup)?;
                known.include_cached(cache, &report)?;

                if self.check_fills(order, &report, state, start) {
                    checked.push((
                        order,
                        report.filled_qty.as_decimal(),
                        report.order_status,
                        report.client_order_id,
                    ));
                }
                self.append_replacement_history(
                    order,
                    &mut report,
                    state,
                    cache,
                    &mut predecessors_without_fills,
                    &mut orders,
                )?;
                state.apply_snapshot(order, &report)?;
                orders.push(report);
            }
        }
        let mut omitted_combo_fills = 0;
        let mut nested_legs = None;
        for (activity, order) in self.fill_orders() {
            let Some(order) = order.filter(|row| row.supported()) else {
                omitted_notional_fills |= order.is_some_and(BrokerOrder::unknown_notional_quantity);
                if start.is_some()
                    && (order.is_some_and(BrokerOrder::is_combo_leg)
                        || nested_legs
                            .get_or_insert_with(|| nested_combo_leg_ids(&self.orders))
                            .contains(activity.order_id.as_str()))
                {
                    omitted_combo_fills += 1;
                }
                continue;
            };
            let id = order.report_client_id(state.resolve_order(order, None)?)?;
            let fill = activity.order_fill(order, account_id, Some(id), ts_init)?;
            fills.push(fill);
        }
        // A queued stream fill can predate recovery of its broker UUID
        for fill in &mut self.fills {
            if let Some(owner) = state.client_for(fill.venue_order_id) {
                fill.client_order_id = Some(owner);
            }
        }

        // Dispatch can precede application. Only the cache proves that a fill was booked
        fills.append(&mut self.fills);
        fills.retain(|fill| {
            let new = known.record(fill);
            if new {
                predecessors_without_fills.remove(&fill.venue_order_id);
            }
            new
        });
        fills.sort_by_key(|fill| fill.ts_event);

        // The engine reconciles cached fills per UUID. Only emit a predecessor
        // before the current close if it has a new execution to apply.
        if !predecessors_without_fills.is_empty() {
            orders.retain(|report| !predecessors_without_fills.contains(&report.venue_order_id));
        }

        if omitted_notional_fills {
            self.complete = false;
        }
        if omitted_combo_fills > 0 {
            log::warn!(
                "Alpaca bounded startup history omits {omitted_combo_fills} combo leg fill activities"
            );
            self.complete = false;
        }

        for (row, filled_qty, status, client) in checked {
            let history = replacements::confirmed_history(row, &self.orders)?;

            if status == OrderStatus::PendingCancel && row.replaces.is_some() {
                known.check_predecessors(row, row.report_client_id(client)?, &history)?;
            }
            let missing = filled_qty - known.covered(row, &history)?;

            if missing > Decimal::ZERO {
                let venue_id = &row.id;
                log::warn!(
                    "Alpaca startup fill reports for order {venue_id} are short by {missing}"
                );
                self.complete = false;
            }
        }

        if is_node_startup {
            self.check_history_instruments(cache, &orders, &fills);
        }

        Ok((orders, fills))
    }

    fn ensure_working_order_instrument(
        cache: &Cache,
        report: &OrderStatusReport,
        is_node_startup: bool,
    ) -> anyhow::Result<()> {
        let status = report.order_status;
        if !(status.is_open() || status.is_inflight())
            || cache.instrument(&report.instrument_id).is_some()
        {
            return Ok(());
        }

        // The node also needs a definition to import an unclaimed external order
        let required = is_node_startup
            || cache.external_order_claim(&report.instrument_id).is_some()
            || report
                .client_order_id
                .and_then(|id| cache.order(&id))
                .is_some_and(|order| {
                    order.instrument_id() == report.instrument_id
                        && order.account_id().is_none_or(|id| id == report.account_id)
                });
        ensure!(
            !required,
            "Alpaca working order {} requires unavailable instrument definition {}",
            report.venue_order_id,
            report.instrument_id,
        );
        Ok(())
    }

    fn check_history_instruments(
        &mut self,
        cache: &Cache,
        orders: &[OrderStatusReport],
        fills: &[FillReport],
    ) {
        // Alpaca reports retain exact values even when the engine cannot apply them
        let mut missing = HashSet::new();
        for id in orders
            .iter()
            .filter(|order| order.order_status.is_closed())
            .map(|order| order.instrument_id)
            .chain(fills.iter().map(|fill| fill.instrument_id))
        {
            if cache.instrument(&id).is_none() && missing.insert(id) {
                log::warn!(
                    "Alpaca startup history is incomplete: missing instrument definition {id}"
                );
                self.complete = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use axum::{
        Json, Router,
        extract::{Path, Query},
        routing::get,
    };
    use nautilus_common::{clients::ExecutionClient, live::runner::set_exec_event_sender};
    use nautilus_live::config::LiveNodeConfig;
    use nautilus_model::{
        enums::{OrderSide, OrderType},
        identifiers::{ClientOrderId, InstrumentId},
        instruments::stubs::equity_aapl,
        orders::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use rstest::rstest;
    use serde_json::json;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        sync::Barrier,
        task::JoinSet,
        time::timeout,
    };

    use super::*;
    use crate::{
        config::{AlpacaDataClientConfig, AlpacaExecutionClientConfig},
        http::tests::spend_trading_quota,
    };

    #[test]
    fn dropping_startup_read_releases_pending_fills_and_allows_retry() {
        let state = Mutex::new(OrderState::default());
        let read = StartupRead::begin(&state, None).unwrap();
        assert!(StartupRead::begin(&state, None).is_err());
        drop(read);
        assert!(state.lock().unwrap().startup.pending.is_none());
        assert!(StartupRead::begin(&state, None).is_ok());
    }

    fn pending_order(id: &str, replaces: Option<&str>, filled: &str) -> BrokerOrder {
        serde_json::from_value(json!({
            "id":id, "client_order_id":"local", "symbol":"SPY", "asset_class":"us_equity",
            "type":"limit", "side":"buy", "time_in_force":"day", "qty":"4", "limit_price":"100",
            "status":"pending_cancel", "filled_qty":filled, "replaces":replaces,
            "created_at":"2026-11-18T15:30:00Z"
        }))
        .unwrap()
    }

    #[rstest]
    #[case::more_filled("partially_filled", "partially_filled", "2", false)]
    #[case::newer("partially_filled", "pending_cancel", "1", true)]
    #[case::closed("partially_filled", "canceled", "1", false)]
    #[case::replaced("partially_filled", "replaced", "1", false)]
    #[case::fill_during_replace("pending_replace", "filled", "4", true)]
    fn merge_preserves_order_progress_and_nested_legs(
        #[case] initial: &str,
        #[case] status: &str,
        #[case] filled: &str,
        #[case] newer: bool,
        #[values(false, true)] reverse: bool,
    ) {
        let mut open = pending_order("parent", None, "1");
        open.status = initial.into();
        open.replaced_by = (initial == "pending_replace").then(|| "next".into());
        open.legs = Some(vec![pending_order("child", None, "0")]);
        let mut advanced = pending_order("parent", None, filled);
        advanced.status = status.into();
        advanced.replaced_by = (status == "replaced").then(|| "next".into());
        let later = "2026-11-18T15:30:01Z".to_owned();

        if newer {
            advanced.updated_at = Some(later);
        } else {
            open.updated_at = Some(later);
        }
        let mut rows = [open, advanced];

        if reverse {
            rows.reverse();
        }
        let mut orders = BTreeMap::new();

        for row in rows {
            merge_order(&mut orders, row).unwrap();
        }
        let parent = &orders["parent"];
        assert_eq!(parent.status, status);
        assert_eq!(parent.filled_qty, filled.parse::<Decimal>().unwrap());
        assert_eq!(parent.replaced_by.is_some(), status == "replaced");
        assert_eq!(parent.legs.as_ref().unwrap()[0].id, "child");
    }

    #[rstest]
    #[case::partial("new", OrderStatus::PartiallyFilled)]
    #[case::cancel("pending_cancel", OrderStatus::PendingCancel)]
    #[case::modify("pending_replace", OrderStatus::PendingUpdate)]
    #[case::canceled("canceled", OrderStatus::Canceled)]
    #[case::expired("expired", OrderStatus::Expired)]
    fn activity_keeps_newer_broker_terms(#[case] status: &str, #[case] expected: OrderStatus) {
        let mut row = pending_order("current", None, "0");
        row.status = status.into();
        let mut snapshot = Snapshot::default();
        snapshot.fill_progress.insert(
            row.id.clone(),
            FillProgress {
                cum_qty: Decimal::new(125, 3),
                ts_event: row.accepted_time().unwrap(),
            },
        );
        row.updated_at = Some("2026-11-18T15:30:01Z".into());
        let report = snapshot
            .order_report(&row, &OrderState::default(), "ALPACA-001".into(), now())
            .unwrap()
            .unwrap();
        assert_eq!(report.filled_qty, Quantity::from("0.125"));
        assert_eq!(report.quantity, Quantity::from(4));
        assert_eq!(report.order_status, expected);
        assert_eq!(report.ts_last, row.last_update_time().unwrap());
    }

    #[rstest]
    fn interrupted_read_preserves_only_the_last_successful_coverage() {
        let row = pending_order("current", None, "1");
        let venue = row.venue_id().unwrap();
        let report = row.to_report("ALPACA-001".into(), None, now()).unwrap();
        let state = Mutex::new(OrderState::default());
        {
            let _read = StartupRead::begin(&state, None).unwrap();
            state.lock().unwrap().startup.finish(&[report]).unwrap();
        }
        {
            let _read = StartupRead::begin(&state, None).unwrap();
            let mut state = state.lock().unwrap();
            state.startup.end_read();
            assert!(state.startup.finish(&[]).is_err());
            assert!(state.startup.as_report(venue, &row));
            assert!(
                !state
                    .startup
                    .as_report(venue, &pending_order("current", None, "2"))
            );
        }
        {
            let _read = StartupRead::begin(&state, None).unwrap();
            state.lock().unwrap().startup.finish(&[]).unwrap();
        }
        assert!(!state.lock().unwrap().startup.as_report(venue, &row));
    }

    #[rstest]
    fn pending_cancel_checks_each_predecessor_after_a_missing_history_row() {
        let b = pending_order("B", Some("A"), "1");
        let c = pending_order("C", Some("B"), "2");
        let d = pending_order("D", Some("C"), "3");
        let history = [&b, &c];
        let client = ClientOrderId::from("local");
        let mut known = FillCoverage::default();
        let check = |known: &FillCoverage| known.check_predecessors(&d, client, &history);
        let error = check(&known).unwrap_err().to_string();
        assert!(error.contains("cannot verify predecessor A"), "{error}");
        known.add("A".into(), "first".into(), Decimal::ONE);
        let error = check(&known).unwrap_err().to_string();
        assert!(error.contains("predecessor C missing 1"), "{error}");
        known.add("C".into(), "second".into(), Decimal::ONE);
        check(&known).unwrap();
        assert_eq!(
            d.filled_qty - known.covered(&d, &history).unwrap(),
            Decimal::ONE
        );
    }

    fn execution_client(listener: &TcpListener, cache: Cache) -> AlpacaExecutionClient {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_live::ExecutionClientCore;
        use nautilus_model::enums::{AccountType, OmsType};

        let config = AlpacaExecutionClientConfig::builder()
            .api_key("fixture".into())
            .api_secret("fixture".into())
            .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
            .build();
        let core = ExecutionClientCore::new(
            "TEST-001".into(),
            "ALPACA".into(),
            *ALPACA,
            OmsType::Netting,
            config.account_id,
            AccountType::Margin,
            None,
            Rc::new(RefCell::new(cache)),
        );
        AlpacaExecutionClient::new(core, &config).unwrap()
    }

    #[tokio::test]
    async fn picks_up_leg_exposure_if_parent_fills_during_position_read() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let open_parent = serde_json::from_value(json!({
            "id":"parent","client_order_id":"manual","order_class":"mleg","type":"limit",
            "qty":"1","filled_qty":"0","limit_price":"1","status":"new",
            "time_in_force":"day","created_at":"2026-11-18T18:00:00Z",
            "legs":[{"id":"child","client_order_id":"child","symbol":"SPY261218C00650000",
                "asset_class":"us_option","side":"buy","status":"new","filled_qty":"0",
                "type":"limit","time_in_force":"day","created_at":"2026-11-18T18:00:00Z"}]
        }))
        .unwrap();
        let mut snapshot = Snapshot {
            orders: BTreeMap::from([("parent".into(), open_parent)]),
            complete: true,
            ..Default::default()
        };
        let filled = Arc::new(AtomicBool::new(false));
        let positions_read = filled.clone();
        let (reads, mut times) = tokio::sync::mpsc::unbounded_channel();
        let positions_read_at = reads.clone();
        let app=Router::new()
            .route("/v2/positions",get(move || {
                positions_read_at.send(now()).unwrap();
                let updated = positions_read.load(Ordering::SeqCst);
                async move {Json(if updated {json!([
                    {"asset_class":"us_option","symbol":"SPY261218C00650000","qty":"1","side":"long","avg_entry_price":"1.80"},
                    {"asset_class":"us_option","symbol":"SPY261218C00655000","qty":"1","side":"short","avg_entry_price":"1.40"}
                ])}else{json!([])})}
            }))
            .route("/v2/orders",get(move || {
                reads.send(now()).unwrap();
                filled.store(true,Ordering::SeqCst);
                async {Json(json!([]))}
            }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = execution_client(&listener, Cache::default());
        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let (positions, parents, positions_at) = snapshot
            .positions_and_open_parents(
                &StartupRead::begin(&client.orders, None).unwrap(),
                &client,
                &HashSet::from(["SPY261218C00650000".into()]),
            )
            .await
            .unwrap();
        let reads: Vec<_> = std::iter::from_fn(|| times.try_recv().ok()).collect();
        assert_eq!(reads.len(), 4);
        assert!((reads[2]..=reads[3]).contains(&positions_at));
        assert!(parents.is_empty());
        assert_eq!(positions.len(), 2);
        assert_eq!(
            positions[0].signed_qty().unwrap(),
            rust_decimal::Decimal::ONE
        );
        assert_eq!(
            positions[1].signed_qty().unwrap(),
            -rust_decimal::Decimal::ONE
        );
        server.abort();
    }

    fn filled_order(id: &str, qty: usize) -> serde_json::Value {
        json!({
            "id": id, "client_order_id": id, "symbol": "SPY", "asset_class": "us_equity",
            "type": "limit", "side": "buy", "time_in_force": "gtc", "status": "filled",
            "qty": qty.to_string(), "filled_qty": qty.to_string(), "filled_avg_price": "600.00",
            "limit_price": "600.00", "created_at": "2026-11-25T15:30:00Z",
        })
    }

    fn fill_activity(id: &str, cumulative: usize) -> serde_json::Value {
        json!({
            "id": format!("fill-{id}-{cumulative}"), "order_id": id, "symbol": "SPY",
            "side": "buy", "qty": "1", "price": "600.00", "cum_qty": cumulative.to_string(),
            "transaction_time": "2026-11-27T15:30:00Z",
        })
    }

    #[tokio::test(start_paused = true)]
    async fn startup_waits_for_quota_between_fill_pages_and_before_positions() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut spy = equity_aapl();
        spy.id = "SPY.ALPACA".into();
        spy.raw_symbol = "SPY".into();
        let instrument = spy.id;
        let mut cache = Cache::default();
        cache.add_instrument(spy.into()).unwrap();
        let mut client = execution_client(&listener, cache);
        let (tx, _events) = tokio::sync::mpsc::unbounded_channel();
        set_exec_event_sender(tx);
        client.start().unwrap();

        // Orders and the first fill page spend the last two calls at 200 requests per minute
        let start = tokio::time::Instant::now();
        spend_trading_quota(&client.http, 200, 198).await;
        let app = Router::new()
            .route("/v2/orders", get(async || Json([filled_order("A", 101)])))
            .route(
                "/v2/account/activities/FILL",
                get(async move |Query(q): Query<HashMap<String, String>>| {
                    if let Some(cursor) = q.get("page_token") {
                        assert_eq!(cursor, "fill-A-100");
                        assert!(start.elapsed() >= Duration::from_millis(300));
                        Json(vec![fill_activity("A", 101)])
                    } else {
                        Json((1..=100).map(|qty| fill_activity("A", qty)).collect())
                    }
                }),
            )
            .route(
                "/v2/positions",
                get(async move || {
                    assert!(start.elapsed() >= Duration::from_millis(600));
                    Json(json!([{
                        "symbol": "SPY", "asset_class": "us_equity", "side": "long",
                        "qty": "101", "avg_entry_price": "600.00",
                    }]))
                }),
            );

        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let mass = timeout(
            LiveNodeConfig::default().timeout_reconciliation,
            client.generate_startup_mass_status(None, &[]),
        )
        .await
        .expect("Startup exceeded the default reconciliation timeout")
        .unwrap()
        .unwrap();
        assert_eq!(mass.order_reports().len(), 1);
        assert_eq!(mass.fill_reports()[&VenueOrderId::from("A")].len(), 101);
        assert_eq!(
            mass.position_reports()[&instrument][0].quantity,
            Quantity::from(101)
        );
        server.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn reconciles_fill_only_orders_as_quota_replenishes() {
        // At 1,000 requests per minute the batch exceeds the two-second per-request timeout
        const ORDERS: usize = 48;
        let fills = (0..ORDERS)
            .map(|i| fill_activity(&i.to_string(), 1))
            .collect::<Vec<_>>();
        let app = Router::new()
            .route("/v2/orders", get(|| async { Json(json!([])) }))
            .route(
                "/v2/account/activities/FILL",
                get(async move || Json(fills)),
            )
            .route(
                "/v2/orders/{id}",
                get(async move |Path(id): Path<String>| Json(filled_order(&id, 1))),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = AlpacaExecutionClientConfig::builder()
            .api_key("fixture-key".into())
            .api_secret("fixture-secret".into())
            .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
            .http_timeout_secs(2)
            .build();
        let http = AlpacaHttpClient::for_execution(&config).unwrap();
        let state = Mutex::new(OrderState::default());
        let start = "2026-11-27T15:00:00Z".parse().unwrap();

        let server = tokio::spawn(axum::serve(listener, app).into_future());
        spend_trading_quota(&http, 1_000, 998).await;
        let result = snapshot(&http, &state, Some(start), None, false)
            .await
            .unwrap();
        assert!(result.complete);
        assert_eq!(result.orders.len(), ORDERS);
        assert_eq!(result.simple_fills().count(), ORDERS);
        server.abort();
    }

    #[tokio::test]
    async fn reconciles_independent_active_order_lookups_concurrently() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let fixture_origin = origin.clone();
        let fixture = tokio::spawn(async move {
            let barrier = Arc::new(Barrier::new(2));
            let mut tasks = JoinSet::new();
            for _ in 0..4 {
                let (socket, _) = listener.accept().await.unwrap();
                let origin = fixture_origin.clone();
                let barrier = Arc::clone(&barrier);
                tasks.spawn(async move {
                    let mut reader = BufReader::new(socket);
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    let url = url::Url::parse(&origin)
                        .unwrap()
                        .join(line.split_whitespace().nth(1).unwrap())
                        .unwrap();
                    loop {
                        line.clear();
                        reader.read_line(&mut line).await.unwrap();
                        if line.trim().is_empty() {
                            break;
                        }
                    }
                    let body = match url.path() {
                        "/v2/orders" | "/v2/account/activities/FILL" => json!([]),
                        "/v2/orders:by_client_order_id" => {
                            let (_, client_id) = url
                                .query_pairs()
                                .find(|(key, _)| key == "client_order_id")
                                .unwrap();
                            barrier.wait().await;
                            json!({
                                "id": format!("venue-{client_id}"), "client_order_id": client_id,
                                "symbol": "QQQ", "asset_class": "us_equity", "type": "limit",
                                "side": "buy", "time_in_force": "day", "status": "new", "qty": "1",
                                "limit_price": "500.00", "filled_qty": "0",
                                "created_at": "2026-11-18T18:00:00Z",
                            })
                        }
                        path => panic!("Unexpected fixture endpoint {path}"),
                    }
                    .to_string();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    reader.get_mut().write_all(response.as_bytes()).await.unwrap();
                });
            }
            while let Some(result) = tasks.join_next().await {
                result.unwrap();
            }
        });
        let config = AlpacaDataClientConfig::builder()
            .api_key("fixture-key".into())
            .api_secret("fixture-secret".into())
            .base_url_http_trading(origin)
            .build();
        let http = AlpacaHttpClient::for_trading_data(&config).unwrap();
        let mut state = OrderState::default();
        for id in ["first", "second"] {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(InstrumentId::from("QQQ.ALPACA"))
                .client_order_id(ClientOrderId::from(id))
                .side(OrderSide::Buy)
                .quantity(Quantity::from(1))
                .price(Price::from("500.00"))
                .build();
            state.register(&order);
        }
        let state = Mutex::new(state);
        let result = timeout(
            Duration::from_secs(5),
            snapshot(&http, &state, Some(UnixNanos::default()), None, false),
        )
        .await
        .expect("Independent order requests should both reach the fixture")
        .unwrap();
        let ids: Vec<_> = result.orders.into_keys().collect();
        assert_eq!(ids, ["venue-first", "venue-second"]);
        fixture.await.unwrap();
    }
}
