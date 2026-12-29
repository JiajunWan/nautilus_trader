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

//! Recovers predecessor executions and option legs alongside periodic order status reports.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Mutex,
};

use anyhow::{Context, ensure};
use futures_util::{StreamExt, stream};
use nautilus_common::{
    cache::Cache,
    messages::execution::{GenerateOrderStatusReport, GenerateOrderStatusReports},
};
use nautilus_live::{ExecutionClientCore, ExecutionEventEmitter};
use nautilus_model::{
    identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
    orders::Order,
    reports::{FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;

use super::{
    AlpacaExecutionClient, OrderLookup, external_combo_report, lock_state, now, order_fills,
    reconciliation::MAX_ORDER_LOOKUPS,
    reconnect_fills::{missing_quantities, predecessor_quantities, publish_fills},
    replacements::{self, Chain},
    reports::{self, BrokerOrder},
    updates::{OrderState, cached_fill_quantities},
};
use crate::http::AlpacaHttpClient;

/// Snapshot of one working order before a status request leaves the node thread.
pub(super) struct CachedFills {
    account: AccountId,
    client: ClientOrderId,
    venue: VenueOrderId,
    total: Decimal,
    by_venue: HashMap<VenueOrderId, Decimal>,
}

impl CachedFills {
    fn snapshot(
        cache: &Cache,
        client: ClientOrderId,
        venue: VenueOrderId,
        account: AccountId,
        instrument: Option<InstrumentId>,
    ) -> Option<Self> {
        let order = cache.order_ref(&client)?;
        if order.is_closed()
            || order.account_id() != Some(account)
            || instrument.is_some_and(|id| order.instrument_id() != id)
        {
            return None;
        }
        let total = order.filled_qty().as_decimal();
        let by_venue = if total.is_zero() {
            HashMap::new()
        } else {
            cached_fill_quantities(&order)
        };
        Some(Self {
            account,
            client,
            venue,
            total,
            by_venue,
        })
    }

    pub(super) fn active(
        core: &ExecutionClientCore,
        state: &OrderState,
        instrument: Option<InstrumentId>,
    ) -> HashMap<VenueOrderId, Self> {
        let cache = core.cache();
        state
            .active_orders()
            .into_iter()
            .filter_map(|(client, venue)| {
                let venue = venue?;
                let known = Self::snapshot(&cache, client, venue, core.account_id, instrument)?;
                Some((venue, known))
            })
            .collect()
    }

    fn is_current(&self, cache: &Cache, state: &OrderState, observed: Decimal) -> bool {
        let Some((venue, filled)) = state.status_target(self.client) else {
            return false;
        };
        let Some(order) = cache.order_ref(&self.client) else {
            return false;
        };
        venue == self.venue
            && !order.is_closed()
            && order.account_id() == Some(self.account)
            && order
                .venue_order_id()
                .is_none_or(|id| id == venue || state.is_superseded(id))
            && filled.max(order.filled_qty().as_decimal()) <= observed
    }

    /// The live node collects the current UUID separately after accepting the status.
    async fn recover(
        &self,
        http: &AlpacaHttpClient,
        order: &BrokerOrder,
        previous: &[BrokerOrder],
    ) -> anyhow::Result<Vec<FillReport>> {
        // A targeted lookup already read every successor of the cached UUID
        let oldest = previous.first().unwrap_or(order);
        let history = replacements::read_history(http, oldest, &BTreeMap::new()).await?;
        let expected = predecessor_quantities(history.iter().chain(previous))?;
        let missing = missing_quantities(&expected, &self.by_venue);
        let mut fills = Vec::new();
        let report = order.to_report(self.account, Some(self.client), now())?;
        for (venue, gap) in missing {
            match order_fills(http, &report, venue).await {
                Ok((rows, _)) => fills.extend(rows),
                Err(e) => {
                    log::warn!("Cannot recover Alpaca fills for {venue} (missing {gap}): {e:#}");
                }
            }
        }
        fills.sort_by_key(|fill| fill.ts_event);
        Ok(fills)
    }

    async fn collect_recovery(
        &self,
        http: &AlpacaHttpClient,
        order: &BrokerOrder,
        previous: &[BrokerOrder],
    ) -> Option<(ClientOrderId, Vec<FillReport>)> {
        // A verified path from a bound group member identifies its successor before binding
        let bound = if previous.is_empty() {
            Some(self.venue)
        } else {
            order.venue_id().ok()
        };
        if order.confirmed_predecessor().is_some()
            && order.filled_qty > self.total
            && order.supported()
            && !order.is_notional()
            && order.supports_fill_recovery(bound)
        {
            match self.recover(http, order, previous).await {
                Ok(fills) => return Some((self.client, fills)),
                Err(e) => log::warn!(
                    "Cannot recover Alpaca replacement history for {}: {e:#}",
                    order.id
                ),
            }
        }
        None
    }
}

pub(super) struct StatusQuery {
    lookup: OrderLookup,
    cached: CachedFills,
}

impl StatusQuery {
    pub(super) async fn collect(self, http: &AlpacaHttpClient) -> anyhow::Result<CollectedStatus> {
        let chain = self.lookup.read(http).await?;
        let recovery = match &chain {
            Some(chain) => {
                self.cached
                    .collect_recovery(http, &chain.current, &chain.previous)
                    .await
            }
            None => None,
        };
        Ok(CollectedStatus {
            query: self,
            chain,
            recovery,
        })
    }
}

pub(super) struct CollectedStatus {
    query: StatusQuery,
    chain: Option<Chain>,
    recovery: Option<(ClientOrderId, Vec<FillReport>)>,
}

impl CollectedStatus {
    pub(super) fn finish(
        self,
        core: &ExecutionClientCore,
        state: &Mutex<OrderState>,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let StatusQuery { lookup, cached } = self.query;
        let client = cached.client;
        let mut state = lock_state(state)?;

        // The stream or the node can supersede the lookup, including a negative result
        let observed = self
            .chain
            .as_ref()
            .map_or(cached.total, |chain| chain.current.filled_qty);
        ensure!(
            cached.is_current(&core.cache(), &state, observed),
            "Alpaca status lookup for {client} is no longer current"
        );
        let Some(order) = lookup.confirm(self.chain, &mut state, emitter)? else {
            return Ok(None);
        };
        CollectedOrder {
            order,
            recovery: self.recovery,
        }
        .finish_status(core, &mut state, emitter, lookup.client, lookup.instrument)
        .map(Some)
    }
}

pub(super) struct CollectedOrder {
    pub(super) order: BrokerOrder,
    // A verified replacement can have no outstanding predecessor fills
    recovery: Option<(ClientOrderId, Vec<FillReport>)>,
}

impl CollectedOrder {
    async fn collect(
        http: &AlpacaHttpClient,
        order: BrokerOrder,
        cached: Option<&CachedFills>,
    ) -> Self {
        let recovery = match cached {
            Some(known) => known.collect_recovery(http, &order, &[]).await,
            None => None,
        };
        Self { order, recovery }
    }

    pub(super) fn finish_status(
        self,
        core: &ExecutionClientCore,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        owner: Option<ClientOrderId>,
        instrument: Option<InstrumentId>,
    ) -> anyhow::Result<OrderStatusReport> {
        let order = &self.order;
        ensure!(
            order.status != "replaced",
            "Alpaca order {} was replaced without a confirmed successor",
            order.id,
        );
        if let Some(report) = state.order_report(order, core.account_id, owner, now())? {
            self.finish(core, state, emitter, &report)?;
            return Ok(report);
        }
        external_combo_report(core, state, order, instrument, now())?.with_context(|| {
            format!(
                "Cannot confirm Alpaca order {} (status {})",
                order.id, order.status
            )
        })
    }

    /// Applies a single or bulk status result before publishing any recovered fills.
    pub(super) fn finish(
        self,
        core: &ExecutionClientCore,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
        report: &OrderStatusReport,
    ) -> anyhow::Result<()> {
        // Only the leg events update option positions
        if self.order.is_filled_combo() {
            return state.apply_combo(&self.order, emitter, None);
        }

        if let Some((client, _)) = &self.recovery {
            ensure!(
                report.client_order_id == Some(*client),
                "Alpaca replacement {} changed owner during fill recovery",
                self.order.id
            );
            if state.venue_for(*client) != Some(report.venue_order_id) {
                state.validate_query_row(
                    &self.order,
                    Some(*client),
                    Some(report.instrument_id),
                    false,
                )?;
            }
        }

        // A confirmed successor becomes the command target even without missing fills
        state.remember_advanced_instructions(&self.order)?;
        state.confirm_replacement(&self.order, emitter, None)?;
        state.observe_cancel(&self.order)?;
        state.observe_external_replacement(report);

        let Some((client, mut fills)) = self.recovery else {
            return Ok(());
        };
        if fills.is_empty() {
            return Ok(());
        }
        {
            let cache = core.cache();
            let Some(order) = cache.order_ref(&client) else {
                return Ok(());
            };
            ensure!(
                order.account_id() == Some(core.account_id)
                    && order.instrument_id() == report.instrument_id
                    && Some(order.order_side()) == report.order_side,
                "Alpaca replacement does not match cached order {client}"
            );
            let history = order.venue_order_ids();
            let seen = order.trade_ids();
            fills.retain(|fill| {
                let venue = fill.venue_order_id;
                if !state.is_superseded(venue)
                    || state.client_for(venue) != Some(client)
                    || !history.contains(&&venue)
                {
                    log::warn!("Ignoring unconfirmed Alpaca predecessor {venue} for {client}");
                    return false;
                }
                !seen.contains(&&fill.trade_id)
            });
        }
        publish_fills(state, emitter, fills)
    }
}

impl AlpacaExecutionClient {
    pub(super) fn status_query(&self, cmd: &GenerateOrderStatusReport) -> Option<StatusQuery> {
        let state = self.order_state().ok()?;
        let lookup = OrderLookup::resolve(
            &state,
            cmd.client_order_id,
            cmd.venue_order_id,
            cmd.instrument_id,
        )
        .ok()?;
        let client = lookup.client?;
        let (venue, _) = state.status_target(client)?;
        if lookup.group.is_some() || lookup.venue != Some(venue) {
            return None;
        }
        let cached = CachedFills::snapshot(
            &self.core.cache(),
            client,
            venue,
            self.core.account_id,
            cmd.instrument_id,
        )?;
        Some(StatusQuery { lookup, cached })
    }

    pub(super) async fn collect_status_order(
        &self,
        order: BrokerOrder,
    ) -> anyhow::Result<CollectedOrder> {
        let account = self.core.account_id;
        let known = if order.confirmed_predecessor().is_some() {
            let state = self.order_state()?;
            state.broker_order_client_id(&order)?.and_then(|client| {
                CachedFills::snapshot(
                    &self.core.cache(),
                    client,
                    state.venue_for(client)?,
                    account,
                    None,
                )
            })
        } else {
            None
        };
        Ok(CollectedOrder::collect(&self.http, order, known.as_ref()).await)
    }
}

pub(super) async fn collect_orders(
    http: &AlpacaHttpClient,
    cmd: &GenerateOrderStatusReports,
    cached: &HashMap<VenueOrderId, CachedFills>,
) -> anyhow::Result<Vec<CollectedOrder>> {
    let orders =
        reports::orders_for_status_reports(http, cmd, |id| cached.contains_key(&id)).await?;
    Ok(stream::iter(orders)
        .map(|order| {
            let known = order.confirmed_predecessor().and_then(|previous| {
                [order.id.as_str(), previous]
                    .into_iter()
                    .find_map(|id| cached.get(&VenueOrderId::new_checked(id).ok()?))
            });
            CollectedOrder::collect(http, order, known)
        })
        .buffered(MAX_ORDER_LOOKUPS)
        .collect()
        .await)
}
