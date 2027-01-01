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

//! Verified Alpaca replacement links, oldest order first.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Mutex,
};

use futures_util::{StreamExt, stream};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{ClientOrderId, VenueOrderId},
    orders::Order,
};

use super::{
    AlpacaExecutionClient, lock_state,
    reconciliation::MAX_ORDER_LOOKUPS,
    reports::{self, BrokerOrder},
    updates::OrderState,
};
use crate::{
    http::{AlpacaHttpClient, is_http_error},
    provider::instrument_id,
};

/// Resolves pending replacements after all pages have arrived, independent of row order.
pub(super) fn hidden_orders<'a>(
    rows: impl IntoIterator<Item = &'a BrokerOrder> + Clone,
    is_current: impl Fn(VenueOrderId) -> bool,
) -> anyhow::Result<HashSet<String>> {
    let pending: HashMap<_, _> = rows
        .clone()
        .into_iter()
        .filter(|row| row.awaiting_replacement())
        .map(|row| (row.id.as_str(), row))
        .collect();
    let mut hidden = HashSet::new();
    for row in rows {
        if row.is_replacement_proposal() {
            if !is_current(row.venue_id()?) {
                hidden.insert(row.id.clone());
            }
            continue;
        }
        if row.replaced_by.is_some() && !row.awaiting_replacement() && row.status != "filled" {
            hidden.insert(row.id.clone());
        }
        if let Some(parent) = row.replaces.as_deref().and_then(|id| pending.get(id))
            && (row.confirmed_predecessor().is_some() || row.status == "replaced")
        {
            if parent.replaced_by.is_some() {
                check_link(parent, row)?;
            }
            hidden.insert(parent.id.clone());
        }
    }
    Ok(hidden)
}

pub(super) struct Chain {
    pub(super) previous: Vec<BrokerOrder>,
    pub(super) current: BrokerOrder,
}

/// Follows a cached UUID or a client lookup without losing intermediate replacements.
pub(super) async fn lookup(
    http: &AlpacaHttpClient,
    client: Option<ClientOrderId>,
    venue: Option<VenueOrderId>,
    snapshot: Option<(&BTreeMap<String, BrokerOrder>, bool)>,
) -> anyhow::Result<Option<Chain>> {
    // Group parents need a nested lookup even when their replacement appears in the flat list
    let simple_row = |id: &str| {
        let (orders, _) = snapshot?;
        orders.get(id).filter(|row| row.is_simple())
    };
    let allow_pending = snapshot.is_none_or(|(_, node_startup)| node_startup);

    let mut current = match venue
        .and_then(|id| simple_row(id.as_str()))
        .filter(|row| row.replaced_by.is_some())
    {
        Some(row) => row.clone(),
        None => {
            let Some(row) =
                reports::find_order(http, client.as_ref().map(ClientOrderId::as_str), venue)
                    .await?
            else {
                return Ok(None);
            };

            if venue.is_none()
                && let Some(id) = client
            {
                anyhow::ensure!(
                    row.client_order_id == id.as_str(),
                    "Alpaca client order lookup for {id} returned {}",
                    row.client_order_id
                );
            }
            row
        }
    };
    let mut previous = Vec::new();
    let mut seen = HashSet::new();

    while let Some(id) = &current.replaced_by {
        anyhow::ensure!(
            seen.insert(current.venue_id()?),
            "Cycle in Alpaca order replacements for {}",
            current.id
        );
        if current.status == "filled" {
            break;
        }
        let next = match simple_row(id) {
            Some(row) => row.clone(),
            // Targeted reads and node startup can keep the working original.
            // Reconnect still requires a resolved chain before enabling commands.
            None if allow_pending && current.awaiting_replacement() => {
                let venue = VenueOrderId::new_checked(id)?;
                let Some(next) = reports::find_order(http, None, Some(venue)).await? else {
                    break;
                };
                next
            }
            None => reports::exact_order(http, VenueOrderId::new_checked(id)?).await?,
        };
        check_link(&current, &next)?;
        if snapshot.is_none() && current.awaiting_replacement() && next.is_replacement_proposal() {
            break;
        }
        previous.push(current);
        current = next;
    }
    Ok(Some(Chain { previous, current }))
}

fn check_link(previous: &BrokerOrder, next: &BrokerOrder) -> anyhow::Result<()> {
    anyhow::ensure!(
        previous.links_to(next),
        "Alpaca order {} does not confirm replacement {}",
        previous.id,
        next.id,
    );
    Ok(())
}

pub(super) fn confirmed_history<'a>(
    row: &'a BrokerOrder,
    orders: &'a BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<Vec<&'a BrokerOrder>> {
    let mut history = Vec::new();
    let mut current = row;

    while let Some(previous) = current.replaces.as_ref().and_then(|id| orders.get(id)) {
        check_link(previous, current)?;
        anyhow::ensure!(
            history.len() < orders.len(),
            "Invalid Alpaca replacement history for {}",
            row.id,
        );
        history.push(previous);
        current = previous;
    }
    history.reverse();
    Ok(history)
}

pub(super) async fn read_history(
    http: &AlpacaHttpClient,
    order: &BrokerOrder,
    predecessors: &BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<Vec<BrokerOrder>> {
    let mut rows = Vec::new();
    let mut seen = HashSet::from([order.venue_id()?]);

    loop {
        let next = rows.last().unwrap_or(order);
        let Some(id) = &next.replaces else {
            break;
        };
        let venue = VenueOrderId::new_checked(id)?;
        anyhow::ensure!(
            seen.insert(venue),
            "Cycle in Alpaca replacement history for {}",
            order.id
        );
        let previous = match predecessors.get(id) {
            Some(row) => row.clone(),
            None => reports::exact_order(http, venue).await?,
        };
        check_link(&previous, next)?;
        rows.push(previous);
    }
    rows.reverse();
    Ok(rows)
}

impl AlpacaExecutionClient {
    /// Reuses open-order discovery so cached orders advance before `LiveNode` starts the strategy.
    pub(super) async fn cached_replacements(
        &self,
        open: Vec<BrokerOrder>,
    ) -> anyhow::Result<BTreeMap<String, BrokerOrder>> {
        if open.is_empty() {
            return Ok(BTreeMap::new());
        }

        let mut rows = {
            let state = self.order_state()?;
            let cache = self.core.cache();
            let instruments: HashSet<_> = state
                .active_orders()
                .into_iter()
                .filter_map(|(id, _)| cache.order_ref(&id).map(|order| order.instrument_id()))
                .collect();
            let mut rows = BTreeMap::new();

            for row in open {
                if instruments.contains(&instrument_id(&row.symbol)?)
                    && state.client_for(row.venue_id()?).is_none()
                {
                    rows.insert(row.id.clone(), row);
                }
            }
            rows
        };
        complete_history(&self.http, &self.orders, &mut rows).await?;
        Ok(rows)
    }
}

/// Fetches missing ancestors of working orders, including zero-fill replacements.
pub(super) async fn complete_history(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    rows: &mut BTreeMap<String, BrokerOrder>,
) -> anyhow::Result<bool> {
    let known = &*rows;
    let mut tips = Vec::new();

    {
        let state = lock_state(state)?;

        for row in known.values().filter(|row| row.is_working_replacement()) {
            let venue = row.venue_id()?;

            if state.is_superseded(venue) {
                continue;
            }

            // A restored binding covers zero-fill history without reading earlier orders again
            if row.filled_qty.is_zero()
                && let Some(client) = state.client_for(venue)
                && let Some(previous) = row.confirmed_predecessor()
                && state.client_for(VenueOrderId::new_checked(previous)?) == Some(client)
            {
                continue;
            }
            tips.push(row);
        }
    }

    let histories = stream::iter(tips)
        .map(|tip| async move { (tip.id.clone(), read_history(http, tip, known).await) })
        .buffered(MAX_ORDER_LOOKUPS)
        .collect::<Vec<_>>()
        .await;
    let mut complete = true;

    for (id, result) in histories {
        match result {
            Ok(history) => {
                for row in history {
                    rows.entry(row.id.clone()).or_insert(row);
                }
            }
            Err(e) if is_http_error(&e) => {
                log::warn!("Cannot recover Alpaca replacement history for {id}: {e:#}");
                complete = false;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(complete)
}

pub(super) fn bind_snapshot(
    rows: &BTreeMap<String, BrokerOrder>,
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
) -> anyhow::Result<()> {
    for tip in rows
        .values()
        .filter(|row| row.confirmed_predecessor().is_some() && row.supported())
    {
        if state.is_superseded(tip.venue_id()?) {
            continue;
        }
        let mut chain = confirmed_history(tip, rows)?;
        chain.push(tip);
        bind_chain(&chain, state, emitter)?;
    }
    Ok(())
}

/// Checks ownership for the whole path before advancing a tracked order.
pub(super) fn bind_chain(
    chain: &[&BrokerOrder],
    state: &mut OrderState,
    emitter: &ExecutionEventEmitter,
) -> anyhow::Result<()> {
    let mut owner = None;

    for row in chain {
        if let Some(id) = state.broker_order_client_id(row)? {
            anyhow::ensure!(
                owner.is_none_or(|known| known == id),
                "Conflicting owners in Alpaca replacement chain at {}",
                row.id
            );
            owner = Some(id);
        }
    }
    let Some(client) = owner else {
        return Ok(());
    };

    // An unresolved group needs the nested parent to establish its members first
    if state.pending_group_root(client).is_some() {
        return Ok(());
    }

    for row in chain {
        state.validate_query_row(row, Some(client), None, false)?;
    }

    if let Some(active) = state.venue_for(client) {
        anyhow::ensure!(
            chain
                .iter()
                .any(|row| row.id == active.as_str()
                    || row.replaces.as_deref() == Some(active.as_str())),
            "Alpaca replacement chain does not include current order {active} for {client}",
        );
    }

    bind_rows(chain.iter().copied(), state, emitter)?;

    // A restored cache may already know the current UUID but not its earlier aliases
    if let Some((tip, history)) = chain.split_last()
        && state.venue_for(client) == Some(tip.venue_id()?)
    {
        for previous in history {
            state.bind_predecessor(previous.venue_id()?, client);
        }
    }
    Ok(())
}

pub(super) fn bind_rows<'a>(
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
