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

//! Alpaca Trading API execution client for US equities and options.

pub mod fees;
pub mod option_lifecycle;

mod account_instruments;
mod account_refresh;
mod advanced;
mod combos;
mod orders;
mod periodic;
mod reconciliation;
mod reconnect_fills;
mod replacements;
mod reports;
mod stream;
mod updates;

#[cfg(test)]
mod combo_tests;

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    fmt,
    future::Future,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::{Context, ensure};
use async_trait::async_trait;
use indexmap::IndexMap;
use jiff::Timestamp;
use nautilus_common::{
    clients::{ExecutionClient, ExecutionReportTask},
    live::runner::{get_exec_event_sender, try_get_exec_event_sender},
    messages::{
        ExecutionEvent,
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
            GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
            ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
    msgbus::{self, TypedHandler},
};
use nautilus_core::{
    DurationNanos, Params, UUID4, UnixNanos, string::secret::SecretString,
    time::get_atomic_clock_realtime,
};
use nautilus_live::{
    ExecutionClientCore, ExecutionEventEmitter, SocketControlFactory,
    execution::failure::CommandFailure,
    task::{TaskGroup, TaskGroupGuard},
};
use nautilus_model::{
    accounts::AccountAny,
    data::{CustomData, ensure_custom_data_json_registered},
    enums::{AccountType, AssetClass, OmsType, OrderStatus},
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance},
};
use nautilus_network::{
    backoff::ExponentialBackoff, http::HttpClientError, websocket::WebSocketClient,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use self::{
    account_refresh::AccountSnapshots,
    fees::{AlpacaFeeSync, AlpacaFeeSyncSettings, AlpacaFeeSyncUpdate},
    option_lifecycle::{AlpacaOptionSettlementUpdate, SettlementSync},
    orders::{
        OrderGroup, extended_hours, option_order_request, order_list_request, order_request,
        replacement_request,
    },
    reconciliation::{FillScope, StartupScope},
    reports::{BrokerOrder, FillProgress},
    updates::{CancelRoute, OrderState, TradeUpdate},
};
use crate::{
    common::{
        ALPACA,
        credential::AlpacaCredentials,
        enums::AlpacaEnvironment,
        session::{
            Handshake, RetryHandshake, Session, StreamReceiver, handshake_frame, wait_ready,
        },
    },
    config::AlpacaExecutionClientConfig,
    http::{AlpacaApiError, AlpacaHttpClient, RateLimited, broker_rate_limit_delay},
    option_provider::is_option_symbol,
    option_spread,
};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const ORDER_EVENTS_PATTERN: &str = "events.order.*";

struct OrderEventSubscription(TypedHandler<OrderEventAny>);

impl Drop for OrderEventSubscription {
    fn drop(&mut self) {
        msgbus::unsubscribe_order_events(ORDER_EVENTS_PATTERN.into(), &self.0);
    }
}

/// Native Alpaca execution client.
pub struct AlpacaExecutionClient {
    core: ExecutionClientCore,
    environment: AlpacaEnvironment,
    ws_url: String,
    proxy_url: Option<SecretString>,
    http: AlpacaHttpClient,
    emitter: ExecutionEventEmitter,
    socket_factory: SocketControlFactory,
    session: Option<Arc<Session>>,
    orders: Arc<Mutex<OrderState>>,
    order_event_subscription: Option<OrderEventSubscription>,
    cancel_wait: Duration,
    accounts: Arc<AccountSnapshots>,
    session_tasks: TaskGroup,
    command_tasks: TaskGroup,
    fee_sync: Option<AlpacaFeeSyncSettings>,
}

impl fmt::Debug for AlpacaExecutionClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(AlpacaExecutionClient))
            .field("client_id", &self.core.client_id)
            .finish_non_exhaustive()
    }
}

impl AlpacaExecutionClient {
    /// Creates an execution client from the native factory core and Alpaca config.
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoints, credentials, or HTTP transport cannot be configured.
    pub fn new(
        core: ExecutionClientCore,
        config: &AlpacaExecutionClientConfig,
    ) -> anyhow::Result<Self> {
        ensure_custom_data_json_registered::<AlpacaOptionSettlementUpdate>()?;
        if let Some(settings) = &config.fee_sync {
            settings.validate()?;
            ensure_custom_data_json_registered::<AlpacaFeeSyncUpdate>()?;
        }
        let ws_url = config.private_ws_url()?;
        let http = AlpacaHttpClient::for_execution(config)?;
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            core.trader_id,
            core.account_id,
            core.account_type,
            Some(Currency::USD()),
        );
        if let Some(sender) = try_get_exec_event_sender() {
            emitter.set_sender(sender);
        }

        let socket_factory = SocketControlFactory::new(core.client_id, Some(*ALPACA));
        Ok(Self {
            core,
            environment: config.environment,
            ws_url: ws_url.into(),
            proxy_url: config.proxy_url.clone(),
            http,
            emitter,
            socket_factory,
            session: None,
            orders: Arc::new(Mutex::new(OrderState::default())),
            order_event_subscription: None,
            cancel_wait: Duration::from_secs(config.http_timeout_secs),
            accounts: Arc::new(AccountSnapshots::default()),
            session_tasks: TaskGroup::new(),
            command_tasks: TaskGroup::new(),
            fee_sync: config.fee_sync.clone(),
        })
    }

    fn subscribe_order_events(&mut self) {
        if self.order_event_subscription.is_some() {
            return;
        }

        let core = self.core.clone();
        let state = Arc::clone(&self.orders);
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            // Cancel tracking follows the logical order even when its broker UUID changes.
            let reconcile_order = match event {
                OrderEventAny::Accepted(event) => event.reconciliation,
                OrderEventAny::Filled(event) if event.reconciliation => true,
                OrderEventAny::Canceled(event) if event.reconciliation => true,
                OrderEventAny::Expired(event) if event.reconciliation => true,
                OrderEventAny::Rejected(event) if event.reconciliation => true,
                OrderEventAny::PendingCancel(_)
                | OrderEventAny::CancelDenied(_)
                | OrderEventAny::CancelRejected(_) => false,
                _ => return,
            };
            if event.account_id() != Some(core.account_id) {
                return;
            }

            let id = event.client_order_id();
            let cache = core.cache();
            if cache.client_id(&id) != Some(&core.client_id) {
                return;
            }
            let Some(order) = cache.order_ref(&id) else {
                return;
            };

            // Queries can acknowledge or fill a bound order before its private update.
            // Keep the first stream replay of a predecessor on the report path.
            let current = event.venue_order_id() == order.venue_order_id();

            if reconcile_order
                && !current
                && !matches!(
                    order.events_ref().first(),
                    Some(OrderEventAny::Initialized(init)) if init.reconciliation
                )
            {
                return;
            }

            match lock_state(&state) {
                Ok(mut state) if reconcile_order => state.observe_reconciled_order(&order, event),
                Ok(mut state) => state.sync_pending_cancel(&order),
                Err(e) => log::error!("Tracking Alpaca order {id}: {e:#}"),
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENTS_PATTERN.into(), handler.clone(), Some(10));
        self.order_event_subscription = Some(OrderEventSubscription(handler));
    }

    fn register_recovered_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
    ) -> anyhow::Result<()> {
        let mut state = self.order_state()?;
        let spread = option_spread::is_spread(instrument_id);
        let cache = self.core.cache();
        let order = cache.try_order_ref(&client_order_id)?;

        // The engine indexes a new external UUID before applying OrderAccepted
        ensure!(
            order.instrument_id() == instrument_id
                && order.strategy_id() == strategy_id
                && cache.client_order_id(&venue_order_id) == Some(&client_order_id)
                && state
                    .client_for(venue_order_id)
                    .is_none_or(|id| id == client_order_id),
            "Alpaca recovered order identity mismatch for {client_order_id}"
        );
        state.bind_venue_id(venue_order_id, client_order_id);
        let track = if spread {
            !strategy_id.is_external() && !order.is_closed()
        } else {
            order.is_open() && order.venue_order_id() == Some(venue_order_id)
        };
        if !track {
            return Ok(());
        }
        let existing = state
            .working_order(client_order_id, venue_order_id)
            .is_some();
        state.register(&order);
        if !spread || existing {
            return Ok(());
        }
        drop(state);
        // An update can arrive after the startup snapshot but before the engine calls us.
        let http = self.http.clone();
        let orders = Arc::clone(&self.orders);
        let emitter = self.emitter.clone();
        self.spawn("register_external_combo", async move {
            if let Some(parent) = reports::order(&http, None, Some(venue_order_id)).await? {
                apply_combo(&http, &orders, &emitter, &parent, None, || true).await?;
            }
            Ok(())
        })
    }

    fn claimed_spread_legs(&self, scope: &StartupScope) -> HashSet<String> {
        self.core
            .cache()
            .external_order_claim_instrument_ids(None)
            .into_iter()
            .filter(|id| scope.includes(*id) && option_spread::is_spread(*id))
            .filter_map(|id| option_spread::legs(id).ok())
            .flatten()
            .map(|(id, _)| id.symbol.to_string())
            .collect()
    }

    fn trading_state(&self) -> anyhow::Result<MutexGuard<'_, OrderState>> {
        let mut state = self.order_state()?;
        state.startup.end_if_idle();
        Ok(state)
    }

    fn order_state(&self) -> anyhow::Result<MutexGuard<'_, OrderState>> {
        lock_state(&self.orders)
    }

    fn spawn(
        &self,
        command: &'static str,
        task: impl Future<Output = anyhow::Result<()>> + Send + 'static,
    ) -> anyhow::Result<()> {
        let shutdown = self.session_tasks.cancellation_token();
        self.session_tasks.spawn_named(command, async move {
            let result = tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                result = task => result,
            };
            if let Err(error) = result {
                log::error!("Alpaca {command} failed: {error:#}");
            }
        })?;
        Ok(())
    }

    fn spawn_order_command(
        &self,
        command: &'static str,
        unsent: impl FnOnce(&mut OrderState, &ExecutionEventEmitter, &str) + Send + 'static,
        task: impl Future<Output = anyhow::Result<()>> + Send + 'static,
    ) -> anyhow::Result<()> {
        let state = Arc::clone(&self.orders);
        let emitter = self.emitter.clone();
        let shutdown = self.command_tasks.cancellation_token();
        // Arm before admission: the group can drop the future without ever polling it.
        let guard = TaskGroupGuard::new(&[], move || match lock_state(&state) {
            Ok(mut state) => unsent(
                &mut state,
                &emitter,
                "Alpaca client stopped before dispatch",
            ),
            Err(e) => log::error!("Cannot release unsent Alpaca {command}: {e}"),
        });
        self.command_tasks.spawn_named(command, async move {
            if shutdown.is_cancelled() {
                return;
            }
            // Writes dispatch immediately. A cancel waiting for a UUID is owned by CancelState.
            // Once a write can reach the broker, let it finish within the group's drain budget.
            guard.disarm();
            if let Err(error) = task.await {
                log::error!("Alpaca {command} failed: {error:#}");
            }
        })?;
        Ok(())
    }

    fn validate_order_instrument(&self, id: InstrumentId) -> anyhow::Result<()> {
        ensure!(
            !matches!(
                self.core.cache().instrument(&id),
                Some(InstrumentAny::IndexInstrument(_))
            ),
            "Alpaca index {id} is reference data only",
        );
        Ok(())
    }

    fn submit(
        &self,
        orders: &[OrderAny],
        body: Value,
        group: Option<OrderGroup<'_>>,
    ) -> anyhow::Result<()> {
        // All orders in a validated order group share the same instrument.
        if let Err(error) = self
            .validate_order_instrument(orders[0].instrument_id())
            .and_then(|()| self.ensure_trading_ready())
        {
            for order in orders {
                self.emitter.emit_order_denied(order, &error.to_string());
            }
            return Ok(());
        }
        let group_root = group.map(|group| group.root.client_order_id());
        let combo = body["order_class"] == "mleg";
        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let state = Arc::clone(&self.orders);

        {
            let mut state = self.trading_state()?;
            for order in orders {
                self.emitter.try_emit_order_submitted(order)?;
                state.register(order);
                state.begin_submit(order.client_order_id());
            }
            if let Some(group) = group {
                state.begin_group(group.list, group.root.client_order_id(), group.class);
            }
            if let Some(instructions) = body.get("advanced_instructions") {
                state.stage_advanced_instructions(
                    orders[0].client_order_id().to_string(),
                    instructions.clone(),
                );
            }
        }

        let client_ids: Vec<_> = orders.iter().map(Order::client_order_id).collect();
        let pending = client_ids.clone();
        let task = async move {
            let result = async {
                let response = http.post::<BrokerOrder, _>("/v2/orders", &body).await;
                let result = {
                    let mut state = lock_state(&state)?;
                    match response {
                        Ok(order) => {
                            if let Some(root) = group_root {
                                state.bind_group(root, &order).map(|()| {
                                    state.replay_group_updates(&emitter);
                                })
                            } else if combo {
                                state.resolve_order(&order, Some(client_ids[0]))?;
                                state.apply_combo(&order, &emitter, None)
                            } else {
                                state.observe_submit_response(client_ids[0], &order)
                            }
                        }
                        Err(e) => {
                            state.submit_failed(client_ids.iter().copied(), classify(&e), &emitter);
                            Err(e)
                        }
                    }
                };

                if let Some(root) = group_root
                    && result.is_err()
                {
                    let pending = lock_state(&state)?.pending_group_root(root).is_some();
                    if pending {
                        match lookup_order(&http, &state, &emitter, Some(root), None, None).await {
                            Ok(Some(_)) => return Ok(()),
                            Ok(None) => {}
                            Err(e) => log::warn!("Alpaca group {root} remains unresolved: {e:#}"),
                        }
                    }
                    lock_state(&state)?.replay_group_updates(&emitter);
                }
                result
            }
            .await;
            let mut state = lock_state(&state)?;
            for id in client_ids {
                state.finish_submit(id);
            }
            result
        };
        self.spawn_order_command(
            "submit_order",
            move |state, emitter, reason| {
                state.submit_failed(pending, CommandFailure::not_sent(reason), emitter);
                if group_root.is_some() {
                    state.replay_group_updates(emitter);
                }
            },
            task,
        )
    }

    fn submit_request(&self, order: &OrderAny, params: Option<&Params>) -> anyhow::Result<Value> {
        let id = order.instrument_id();
        if option_spread::is_spread(id) {
            let cache = self.core.cache();
            ensure!(
                matches!(cache.instrument(&id), Some(InstrumentAny::OptionSpread(_))),
                "Load the Alpaca spread instrument before submitting its order: {id}",
            );
            let legs = option_spread::legs(id)?;
            let instruments = legs
                .iter()
                .map(|(id, _)| {
                    cache
                        .instrument(id)
                        .with_context(|| format!("Load Alpaca option leg {id} before submitting"))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let spread = option_spread::definition(id, &legs, &instruments, now())?;
            let extended = extended_hours(order, params)?;
            ensure!(
                !extended || spread.asset_class() == AssetClass::Equity,
                "Alpaca index option spreads require regular hours",
            );
            return combos::request(order, &legs, params, extended);
        }
        if is_option_symbol(id.symbol.as_str()) {
            let cache = self.core.cache();
            let Some(InstrumentAny::OptionContract(instrument)) = cache.instrument(&id) else {
                anyhow::bail!(
                    "Load the Alpaca option instrument before submitting its order: {id}"
                );
            };
            return option_order_request(order, params, instrument.asset_class());
        }
        order_request(order, params)
    }

    fn prepare_replacement(
        &self,
        order: &OrderAny,
        cmd: &ModifyOrder,
        replacement_client_id: &str,
    ) -> anyhow::Result<(VenueOrderId, Value)> {
        self.ensure_trading_ready()?;
        let mut state = self.trading_state()?;
        ensure!(
            !order.is_closed() && !state.is_terminal(order.client_order_id()),
            "Cannot modify a closed Alpaca order"
        );
        let venue_id = state.active_order_id(order, cmd.venue_order_id)?;
        let existing = state.advanced_instructions(venue_id);
        let mut payload = replacement_request(order, cmd, venue_id, existing)?;
        let instructions = payload.get("advanced_instructions").or(existing).cloned();
        payload["client_order_id"] = json!(replacement_client_id);
        state.register(order);
        state.begin_replacement(
            order.client_order_id(),
            venue_id,
            replacement_client_id,
            cmd.command_id,
            cmd.quantity,
        )?;
        state.register_alias(replacement_client_id.to_owned(), order.client_order_id());
        if let Some(instructions) = instructions {
            state.stage_advanced_instructions(replacement_client_id.to_owned(), instructions);
        }
        Ok((venue_id, payload))
    }

    fn cancel_all_targets(&self, cmd: &CancelAllOrders) -> anyhow::Result<Vec<CancelOrder>> {
        let cache = self.core.cache();
        let venue = Some(&*ALPACA);
        let instrument = Some(&cmd.instrument_id);
        let account = Some(&self.core.account_id);
        let open = cache.iter_client_order_ids_open(venue, instrument, None, account);
        let inflight = cache.iter_client_order_ids_inflight(venue, instrument, None, account);

        // A dispatched order can still lack an account until OrderSubmitted reaches the cache.
        let dispatched = cache
            .iter_client_order_ids_active_local(venue, instrument, None, None)
            .filter(|id| cache.is_order_dispatched(id));
        let mut ids: Vec<_> = open.chain(inflight).chain(dispatched).collect();
        ids.sort_unstable();
        ids.dedup();

        let state = self.order_state()?;
        let mut cancels = Vec::new();

        for id in ids {
            let Some(order) = cache.order_ref(&id) else {
                continue;
            };

            if cache.client_id(&id) != Some(&self.core.client_id)
                || order
                    .account_id()
                    .is_some_and(|id| id != self.core.account_id)
                || cmd
                    .order_side
                    .is_some_and(|side| side != order.order_side())
                || !state.is_cancel_all_target(&order)
            {
                continue;
            }

            cancels.push(CancelOrder::new(
                cmd.trader_id,
                cmd.client_id,
                order.strategy_id(),
                cmd.instrument_id,
                id,
                order.venue_order_id(),
                cmd.causation_id.unwrap_or(cmd.command_id),
                cmd.ts_init,
                cmd.params.clone(),
                cmd.correlation_id,
            ));
        }

        Ok(cancels)
    }

    fn dispatch_cancel_orders(&self, cancels: Vec<CancelOrder>) -> anyhow::Result<()> {
        let mut first_error = None;

        for cancel in cancels {
            if let Err(e) = self.cancel_order(cancel) {
                first_error.get_or_insert(e);
            }
        }

        first_error.map_or(Ok(()), Err)
    }

    fn ensure_trading_ready(&self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        if let Some(session) = &self.session {
            session.check_ready()?;
        }
        anyhow::bail!("Alpaca trade update stream is unavailable")
    }

    async fn wait_connected(&self, session: &Session) -> anyhow::Result<()> {
        wait_ready(|| {
            Ok(
                session.check_ready()?
                    && self.core.cache().account(&self.core.account_id).is_some(),
            )
        })
        .await
    }

    fn stop_session(&mut self) {
        if let Some(session) = self.session.take() {
            session.stop();
        }
    }

    fn begin_shutdown(&mut self) -> anyhow::Result<()> {
        self.core.clear_session_established();
        self.stop_session();
        self.order_event_subscription.take();
        if self.session_tasks.is_open() {
            self.session_tasks.begin_shutdown();
            self.accounts.invalidate();
            // Retire waiting cancels before an unsent replacement can release its waiter.
            let mut state = self.order_state()?;
            self.command_tasks.begin_shutdown();
            state.startup = reconciliation::StartupFills::default();
            state.stop_waiting_cancels(&self.emitter);
        }
        Ok(())
    }

    async fn drain_tasks(&self) -> anyhow::Result<()> {
        let (session, commands) = tokio::join!(
            self.session_tasks
                .finish_shutdown(SHUTDOWN_TIMEOUT, SHUTDOWN_TIMEOUT),
            self.command_tasks
                .finish_shutdown(SHUTDOWN_TIMEOUT, SHUTDOWN_TIMEOUT),
        );
        session?;
        commands?;
        Ok(())
    }
}

impl Drop for AlpacaExecutionClient {
    fn drop(&mut self) {
        if let Err(e) = self.begin_shutdown() {
            log::warn!("Alpaca execution shutdown failed: {e}");
        }
    }
}

#[async_trait(?Send)]
impl ExecutionClient for AlpacaExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.session_established() && self.session.as_ref().is_some_and(|s| s.is_ready())
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        *ALPACA
    }

    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    fn register_external_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        _ts_init: UnixNanos,
    ) {
        if let Err(e) = self.register_recovered_order(
            client_order_id,
            venue_order_id,
            instrument_id,
            strategy_id,
        ) {
            log::error!("Cannot register Alpaca external order {client_order_id}: {e:#}");
        }
    }

    fn venue_order_ids(
        &self,
        mass_status: &ExecutionMassStatus,
    ) -> Option<IndexMap<ClientOrderId, Vec<VenueOrderId>>> {
        let cache = self.core.cache();
        let state = self.order_state().ok()?;
        let mut histories: IndexMap<_, Vec<_>> = IndexMap::new();

        // Only include predecessors verified during this snapshot, in execution order
        for report in mass_status.order_reports().values() {
            let Some(id) = report.client_order_id else {
                continue;
            };
            let venue = report.venue_order_id;

            if cache.order_exists(&id)
                || cache.client_order_id(&venue).is_some()
                || state.client_for(venue) != Some(id)
            {
                continue;
            }

            if report.order_status.is_closed() && state.is_superseded(venue) {
                histories.entry(id).or_default().push(venue);
            } else if (report.order_status.is_open()
                || report.order_status == OrderStatus::Filled
                || reconciliation::is_partially_filled_close(report))
                && let Some(ids) = histories.get_mut(&id)
            {
                ids.push(venue);
            }
        }
        histories.retain(|_, ids| ids.last().is_some_and(|id| !state.is_superseded(*id)));
        (!histories.is_empty()).then_some(histories)
    }

    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn start(&mut self) -> anyhow::Result<()> {
        self.emitter.set_sender(get_exec_event_sender());
        self.core.set_started();
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.core.set_stopped();
        self.begin_shutdown()
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if let Some(session) = &self.session {
            if session.is_open() {
                self.wait_connected(session).await?;
                self.core.set_session_established();
                return Ok(());
            }
            self.begin_shutdown()?;
        }
        if !self.session_tasks.is_open() {
            self.drain_tasks().await?;
            self.session_tasks.start_generation()?;
            self.command_tasks.start_generation()?;
        }

        {
            let cache = self.core.cache();
            let mut state = self.order_state()?;
            let orders = cache.orders_refs(
                Some(&*ALPACA),
                None,
                None,
                Some(&self.core.account_id),
                None,
            );
            state.restore(orders.iter().map(|order| order.as_ref()));
            state.startup = reconciliation::StartupFills::connected();
        }

        let (session, mut rx) = Session::connect(
            self.ws_url.clone(),
            Vec::new(),
            self.proxy_url.as_ref().map(SecretString::expose_secret),
            self.socket_factory.control("alpaca-user-streams"),
        )
        .await
        .context("Connecting Alpaca private stream")?;
        let epoch = session
            .initial_handshake(&mut rx, self.http.credentials())
            .await?;
        let last_seen = now();
        // Subscribe first so account-changing orders during the initial REST read are buffered.
        let ticket = self.accounts.begin();
        let bootstrap = async {
            let account =
                reports::account_state(&self.http, self.core.account_id, self.core.account_type)
                    .await?;
            let open = self.publish_account_instruments().await;
            let mut rows = self.cached_replacements(open).await?;

            if session.is_current(epoch) {
                self.accounts.publish(ticket, account, &self.emitter)?;
                let mut state = self.order_state()?;
                replacements::bind_snapshot(&rows, &mut state, &self.emitter)?;
                rows.retain(|_, row| row.replaced_by.is_some());
                state.startup.predecessors = rows;
                session.mark_ready(epoch);
            }
            anyhow::Ok(())
        }
        .await;

        if let Err(e) = bootstrap {
            session.disconnect().await;
            return Err(e);
        }

        let task = Arc::new(StreamTask {
            session: Arc::clone(&session),
            http: self.http.clone(),
            emitter: self.emitter.clone(),
            account_type: self.core.account_type,
            state: Arc::clone(&self.orders),
            accounts: Arc::clone(&self.accounts),
        });
        let (settlement_tx, settlement_rx) = watch::channel(epoch);
        self.subscribe_order_events();
        if let Err(error) = self.session_tasks.spawn_named(
            "trade_updates",
            Arc::clone(&task).run(
                rx,
                last_seen,
                settlement_tx,
                self.session_tasks.cancellation_token(),
            ),
        ) {
            self.order_event_subscription.take();
            session.disconnect().await;
            return Err(error.into());
        }
        let sender = get_exec_event_sender();
        let worker =
            SettlementSync::default().run(task, self.environment, settlement_rx, move |update| {
                sender
                    .send(ExecutionEvent::Data(CustomData::from_arc(update)))
                    .context("Publishing Alpaca option settlement update")
            });
        if let Err(error) = self.spawn("option_settlement", worker) {
            log::warn!("Could not start Alpaca option settlement synchronization: {error}");
        }
        self.session = Some(session.clone());
        if let Err(error) = self.wait_connected(&session).await {
            self.disconnect().await?;
            return Err(error);
        }
        log::info!("Connected Alpaca execution client {}", self.core.client_id);
        self.core.set_session_established();
        if let Some(settings) = self.fee_sync.clone() {
            let sender = get_exec_event_sender();
            let worker = AlpacaFeeSync::run_from_http(
                self.http.clone(),
                self.environment,
                settings,
                move |update| {
                    let data = CustomData::from_arc(Arc::new(update));
                    sender
                        .send(ExecutionEvent::Data(data))
                        .context("Publishing Alpaca fee sync update")
                },
            );
            if let Err(error) = self.spawn("fee_sync", worker) {
                log::warn!("Could not start Alpaca fee synchronization: {error}");
            }
        }
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.begin_shutdown()?;
        self.drain_tasks().await
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let account_type = self.core.account_type;
        let accounts = Arc::clone(&self.accounts);
        let ticket = accounts.begin();
        self.spawn("query_account", async move {
            let account = reports::account_state(&http, emitter.account_id(), account_type).await?;
            accounts.publish(ticket, account, &emitter)
        })
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let state = Arc::clone(&self.orders);
        let session = self
            .session
            .as_ref()
            .filter(|s| s.socket.is_active())
            .map(|s| (Arc::clone(s), s.socket.connection_epoch()));

        if let Some(order) = self.core.cache().order(&cmd.client_order_id)
            && order.account_id() == Some(emitter.account_id())
            && order.instrument_id() == cmd.instrument_id
        {
            lock_state(&state)?.register(&order);
        }
        self.spawn("query_order", async move {
            let current = || {
                session
                    .as_ref()
                    .is_none_or(|(s, epoch)| s.is_current(*epoch))
            };
            let Some(order) = lookup_order(
                &http,
                &state,
                &emitter,
                Some(cmd.client_order_id),
                cmd.venue_order_id,
                Some(cmd.instrument_id),
            )
            .await?
            else {
                return Ok(());
            };

            if order.is_filled_combo() {
                apply_combo(&http, &state, &emitter, &order, None, current).await?;
                return Ok(());
            }
            let mut pending = reconnect_fills::PendingFills::query(cmd.client_order_id);
            {
                let mut state = lock_state(&state)?;

                if !current() {
                    return Ok(());
                }
                pending.apply(&mut state, &emitter, order, Vec::new())?;
                if session.is_some() {
                    pending.defer_query(&mut state);
                }
            }
            pending.finish_query(&http, &state, &emitter, current).await
        })
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let request = self.submit_request(&order, cmd.params.as_ref());
        let body = match request {
            Ok(body) => body,
            Err(error) => {
                self.emitter.emit_order_denied(&order, &error.to_string());
                return Ok(());
            }
        };
        self.submit(std::slice::from_ref(&order), body, None)
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let orders = self.core.get_orders_for_list(&cmd.order_list)?;
        let (body, group) = match order_list_request(&orders, cmd.params.as_ref()) {
            Ok(body) => body,
            Err(error) => {
                for order in &orders {
                    self.emitter.emit_order_denied(order, &error.to_string());
                }
                return Ok(());
            }
        };
        self.submit(&orders, body, Some(group))
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let replacement_client_id = UUID4::new().to_string();
        let (venue_id, payload) =
            match self.prepare_replacement(&order, &cmd, &replacement_client_id) {
                Ok(request) => request,
                Err(error) => {
                    self.emitter.emit_order_modify_denied(
                        &order,
                        &error.to_string(),
                        now(),
                        Some(cmd.command_id),
                    );
                    return Ok(());
                }
            };

        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let state = Arc::clone(&self.orders);
        let staged_id = replacement_client_id.clone();
        let task = async move {
            match http
                .patch::<BrokerOrder, _>(&format!("/v2/orders/{venue_id}"), &payload)
                .await
            {
                Ok(replacement) => {
                    let mut state = lock_state(&state)?;
                    state.resolve_order(&replacement, Some(cmd.client_order_id))?;
                    state.remember_advanced_instructions(&replacement)?;
                    state.confirm_replacement(&replacement, &emitter, None)?;
                    state.observe_cancel(&replacement)
                }
                Err(error) => {
                    match classify(&error) {
                        CommandFailure::NotSent(reason) => lock_state(&state)?.deny_replacement(
                            cmd.client_order_id,
                            &staged_id,
                            &reason,
                            &emitter,
                        ),
                        CommandFailure::VenueRejected(reason) => lock_state(&state)?
                            .reject_replacement(
                                cmd.client_order_id,
                                &staged_id,
                                &reason,
                                now(),
                                &emitter,
                            ),
                        CommandFailure::Ambiguous(_) => {}
                    }
                    Err(error)
                }
            }
        };
        self.spawn_order_command(
            "modify_order",
            move |state, emitter, reason| {
                state.deny_replacement(
                    cmd.client_order_id,
                    &replacement_client_id,
                    reason,
                    emitter,
                );
            },
            task,
        )
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let route = self.trading_state()?.plan_cancel(&order, &cmd);
        let route = match route {
            Ok(CancelRoute::Done) => return Ok(()),
            Ok(route) => route,
            Err(error) => {
                deny_cancel(&self.emitter, &order, cmd.command_id, &error.to_string());
                return Ok(());
            }
        };
        let emitter = self.emitter.clone();
        let http = self.http.clone();
        let state = Arc::clone(&self.orders);
        let deadline = Instant::now() + self.cancel_wait;
        let client_id = cmd.client_order_id;
        let command_id = cmd.command_id;
        let direct = match route {
            CancelRoute::Send(venue) => Some(venue),
            _ => None,
        };
        let strategy = order.strategy_id();
        let instrument = order.instrument_id();
        let deny = move |emitter: &ExecutionEventEmitter, venue, reason: &str| {
            emitter.emit_order_cancel_denied_event(
                strategy,
                instrument,
                client_id,
                venue,
                reason,
                now(),
                Some(command_id),
            );
        };
        let task = async move {
            let venue = match route {
                CancelRoute::Send(venue) => venue,
                CancelRoute::Wait(target) => {
                    let target = tokio::time::timeout_at(deadline, target)
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .unwrap_or(Err(
                            "Alpaca cancel timed out waiting for a confirmed order ID",
                        ));
                    let result = {
                        let mut state = lock_state(&state)?;
                        if !state.take_cancel(client_id, command_id) {
                            return Ok(());
                        }
                        match target {
                            Ok(Some(venue)) => state.validate_cancel_target(client_id, venue),
                            other => other,
                        }
                    };
                    match result {
                        Ok(Some(venue)) => venue,
                        Ok(None) => return Ok(()),
                        Err(reason) => {
                            deny_cancel(&emitter, &order, command_id, reason);
                            return Ok(());
                        }
                    }
                }
                CancelRoute::Done => return Ok(()),
            };
            if let Err(error) = http.delete(&format!("/v2/orders/{venue}")).await {
                match classify(&error) {
                    CommandFailure::NotSent(reason) => deny(&emitter, Some(venue), &reason),
                    CommandFailure::VenueRejected(reason) => emitter.emit_order_cancel_rejected(
                        &order,
                        Some(venue),
                        &reason,
                        now(),
                        Some(command_id),
                    ),
                    CommandFailure::Ambiguous(_) => {}
                }
                return Err(error);
            }
            Ok(())
        };
        if let Err(error) = self.spawn_order_command(
            "cancel_order",
            move |state, emitter, reason| {
                if direct.is_some() || state.take_cancel(client_id, command_id) {
                    deny(emitter, direct.or(cmd.venue_order_id), reason);
                }
            },
            task,
        ) {
            log::debug!("Alpaca cancel {command_id} not started: {error}");
        }
        Ok(())
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.dispatch_cancel_orders(self.cancel_all_targets(&cmd)?)
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.dispatch_cancel_orders(cmd.cancels)
    }

    fn generate_order_status_report_task(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> Option<ExecutionReportTask<Option<OrderStatusReport>>> {
        let query = self.status_query(cmd)?;
        let http = self.http.clone();
        let core = self.core.clone();
        let state = Arc::clone(&self.orders);
        let emitter = self.emitter.clone();
        Some(ExecutionReportTask::new(
            async move { query.collect(&http).await },
            move |collected| collected.finish(&core, &state, &emitter),
        ))
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        if let Some(query) = self.status_query(cmd) {
            let collected = query.collect(&self.http).await?;
            return collected.finish(&self.core, &self.orders, &self.emitter);
        }

        let Some(order) = lookup_order(
            &self.http,
            &self.orders,
            &self.emitter,
            cmd.client_order_id,
            cmd.venue_order_id,
            cmd.instrument_id,
        )
        .await?
        else {
            return Ok(None);
        };
        let collected = self.collect_status_order(order).await?;
        let mut state = self.order_state()?;
        let owner = cmd
            .client_order_id
            .or_else(|| cmd.venue_order_id.and_then(|venue| state.client_for(venue)));
        collected
            .finish_status(
                &self.core,
                &mut state,
                &self.emitter,
                owner,
                cmd.instrument_id,
            )
            .map(Some)
    }

    fn generate_order_status_reports_task(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> Option<ExecutionReportTask<Vec<OrderStatusReport>>> {
        let instrument = cmd.instrument_id;
        // Resolving a pending group can replay execution events.
        let state = self.order_state().ok()?;
        if !state.pending_group_roots(instrument).is_empty() {
            return None;
        }
        let cached = periodic::CachedFills::active(&self.core, &state, instrument);
        let http = self.http.clone();
        let command = cmd.clone();
        let state = Arc::clone(&self.orders);
        let core = self.core.clone();
        let emitter = self.emitter.clone();
        Some(ExecutionReportTask::new(
            async move { periodic::collect_orders(&http, &command, &cached).await },
            move |orders| finish_order_reports(&core, &state, &emitter, orders, instrument),
        ))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let pending = self.order_state()?.pending_group_roots(cmd.instrument_id);
        for (root, venue) in pending {
            let parent = lookup_order(
                &self.http,
                &self.orders,
                &self.emitter,
                Some(root),
                venue,
                cmd.instrument_id,
            )
            .await?;
            ensure!(
                parent.is_some() || venue.is_none(),
                "Missing Alpaca group parent {root}"
            );
        }
        let cached =
            periodic::CachedFills::active(&self.core, &*self.order_state()?, cmd.instrument_id);
        let orders = periodic::collect_orders(&self.http, cmd, &cached).await?;
        finish_order_reports(
            &self.core,
            &self.orders,
            &self.emitter,
            orders,
            cmd.instrument_id,
        )
    }

    fn generate_fill_reports_task(
        &self,
        cmd: &GenerateFillReports,
    ) -> Option<ExecutionReportTask<Vec<FillReport>>> {
        if option_spread::is_spread(cmd.instrument_id?) {
            return None;
        }

        let http = self.http.clone();
        let command = cmd.clone();
        let account_id = self.core.account_id;
        let state = Arc::clone(&self.orders);
        let worker_state = Arc::clone(&state);

        Some(ExecutionReportTask::new(
            async move { collect_fill_reports(&http, &worker_state, account_id, &command).await },
            move |reports| finish_fill_reports(&state, reports),
        ))
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let mut result = if cmd.instrument_id.is_some_and(option_spread::is_spread) {
            Vec::new()
        } else {
            let reports =
                collect_fill_reports(&self.http, &self.orders, self.core.account_id, &cmd).await?;
            finish_fill_reports(&self.orders, reports)?
        };

        let combos =
            self.order_state()?
                .combo_orders(cmd.instrument_id, cmd.venue_order_id, cmd.start);
        for (client_id, venue_id) in combos {
            if let Some(snapshot) = reports::order(&self.http, Some(client_id), venue_id).await?
                && snapshot.status == "filled"
                && let Some(order) = self.order_state()?.combo_order(&snapshot)?
            {
                let fill = combos::parent_fill(&snapshot, order, self.core.account_id, now())?;
                if reports::fill_in_window(fill.ts_event, cmd.start, cmd.end) {
                    result.push(fill);
                }
            }
        }
        Ok(result)
    }

    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        self.collect_mass_status(lookback_mins, None).await
    }

    async fn generate_startup_mass_status(
        &self,
        lookback_mins: Option<u64>,
        instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        self.collect_mass_status(lookback_mins, Some(StartupScope::new(instrument_ids)))
            .await
    }

    fn generate_position_status_reports_task(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> Option<ExecutionReportTask<Vec<PositionStatusReport>>> {
        let http = self.http.clone();
        let account_id = self.core.account_id;
        let instrument = cmd.instrument_id;
        Some(ExecutionReportTask::new(
            async move { position_reports(&http, account_id, instrument).await },
            Ok,
        ))
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        position_reports(&self.http, self.core.account_id, cmd.instrument_id).await
    }
}

impl AlpacaExecutionClient {
    async fn collect_mass_status(
        &self,
        lookback_mins: Option<u64>,
        startup: Option<StartupScope>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let ts_init = now();
        let start = lookback_mins
            .map(DurationNanos::try_from_mins)
            .transpose()?
            .map(|duration| ts_init.saturating_sub(duration));
        let epoch = self.session.as_ref().map(|s| s.socket.connection_epoch());
        let is_node_startup = startup.is_some() && self.core.is_started();
        let scope = startup.unwrap_or_default();

        // Only the node's startup call runs outside the execution engine's borrow
        let replacements = is_node_startup.then(|| scope.clone());
        let read = reconciliation::StartupRead::begin(&self.orders, replacements)?;
        let account_id = self.core.account_id;
        let mut status =
            ExecutionMassStatus::new(self.core.client_id, account_id, *ALPACA, ts_init, None);

        if scope.is_empty() {
            self.order_state()?.startup.finish(&[])?;
            status.set_report_window(start, start.is_some());
            return Ok(Some(status));
        }
        let spread_legs = self.claimed_spread_legs(&scope);
        let nested = !spread_legs.is_empty();
        let mut snapshot =
            reconciliation::snapshot(&self.http, &self.orders, start, Some(scope), nested).await?;
        snapshot
            .prepare_startup_orders(&read, &self.http, &self.emitter)
            .await?;
        snapshot
            .recover_startup_fills(self, start, ts_init, FillScope::Snapshot)
            .await?;
        let (positions, parents, positions_at) = snapshot
            .positions_and_open_parents(&read, self, &spread_legs)
            .await?;
        snapshot
            .recover_startup_fills(self, start, ts_init, FillScope::LateCompletions)
            .await?;
        let (orders, fills) = {
            let mut state = self.order_state()?;
            if let (Some(session), Some(epoch)) = (&self.session, epoch) {
                ensure!(
                    session.is_ready_for(epoch),
                    "Alpaca private session changed during startup"
                );
            }
            let (mut orders, fills) = snapshot.mass_reports(
                &mut state,
                &self.core.cache(),
                &self.emitter,
                start,
                ts_init,
                is_node_startup,
            )?;
            for parent in &parents {
                if let Some(report) =
                    external_combo_report(&self.core, &state, parent, None, ts_init)?
                {
                    orders.push(report);
                }
            }
            (orders, fills)
        };
        status.set_report_window(start, start.is_some() && snapshot.complete);
        let mut positions = positions
            .into_iter()
            .filter(|position| snapshot.scope.includes_symbol(&position.symbol))
            .map(|position| position.to_report(account_id, positions_at))
            .collect::<anyhow::Result<Vec<_>>>()?;
        reconciliation::append_flat_positions(
            &snapshot.scope,
            &self.core.cache(),
            account_id,
            &orders,
            &fills,
            &mut positions,
            positions_at,
        )?;
        self.apply_startup_replacements()?;
        {
            let mut state = self.order_state()?;
            state.startup.finish(&orders)?;
            for report in &orders {
                state.remember_report_acceptance(report);
            }
        }
        status.add_order_reports(orders);
        status.add_fill_reports(fills);
        status.add_position_reports(positions);
        Ok(Some(status))
    }
}

async fn position_reports(
    http: &AlpacaHttpClient,
    account_id: AccountId,
    instrument: Option<InstrumentId>,
) -> anyhow::Result<Vec<PositionStatusReport>> {
    reports::positions(http)
        .await?
        .into_iter()
        .filter(|position| instrument.is_none_or(|id| id.symbol.as_str() == position.symbol))
        .map(|position| position.to_report(account_id, now()))
        .collect()
}

fn finish_order_reports(
    core: &ExecutionClientCore,
    state: &Mutex<OrderState>,
    emitter: &ExecutionEventEmitter,
    orders: Vec<periodic::CollectedOrder>,
    instrument: Option<InstrumentId>,
) -> anyhow::Result<Vec<OrderStatusReport>> {
    let mut state = lock_state(state)?;
    let mut result = Vec::new();
    for collected in orders {
        let order = &collected.order;
        let report = match state.order_report(order, core.account_id, None, now())? {
            Some(report) => Some(report),
            None => external_combo_report(core, &state, order, instrument, now())?,
        };
        if let Some(report) = report
            && instrument.is_none_or(|id| id == report.instrument_id)
        {
            collected.finish(core, &mut state, emitter, &report)?;
            result.push(report);
        }
    }
    Ok(result)
}

fn external_combo_report(
    core: &ExecutionClientCore,
    state: &OrderState,
    order: &BrokerOrder,
    instrument_filter: Option<InstrumentId>,
    ts_init: UnixNanos,
) -> anyhow::Result<Option<OrderStatusReport>> {
    let cache = core.cache();
    let Some(identity) = combos::claimed_parent(order, &cache) else {
        return Ok(None);
    };
    let client_id = order.client_id()?;
    if instrument_filter.is_some_and(|id| id != identity.instrument)
        || state.is_superseded(order.venue_id()?)
        || cache.order(&client_id).is_some()
    {
        return Ok(None);
    }
    ensure!(
        matches!(
            cache.instrument(&identity.instrument),
            Some(InstrumentAny::OptionSpread(_))
        ),
        "Alpaca open combo {} matches a strategy claim but its spread definition {} is unavailable",
        order.id,
        identity.instrument,
    );
    combos::validate_closing_leg_claims(order, identity.instrument, core.account_id, &cache)?;
    Ok(Some(order.to_report_for(
        core.account_id,
        Some(client_id),
        ts_init,
        Some(identity),
    )?))
}

struct OrderLookup {
    client: Option<ClientOrderId>,
    venue: Option<VenueOrderId>,
    instrument: Option<InstrumentId>,
    unverified: Option<VenueOrderId>,
    group: Option<(ClientOrderId, ClientOrderId)>,
}

impl OrderLookup {
    fn resolve(
        state: &OrderState,
        client_id: Option<ClientOrderId>,
        venue_id: Option<VenueOrderId>,
        instrument: Option<InstrumentId>,
    ) -> anyhow::Result<Self> {
        let bound = venue_id.and_then(|venue| state.client_for(venue));
        ensure!(
            client_id
                .zip(bound)
                .is_none_or(|(client, owner)| client == owner),
            "Conflicting Alpaca client and venue order IDs: {client_id:?}, {venue_id:?}"
        );
        let group = client_id.and_then(|member| {
            let root = state.pending_group_root(member)?;
            (member == root || state.venue_for(member).is_none()).then_some((root, member))
        });
        let child = group.is_some_and(|(root, member)| root != member);
        let root = group.map(|(root, _)| root).or(client_id);
        let venue = root
            .and_then(|id| state.venue_for(id))
            .or(venue_id.filter(|_| !child));
        Ok(Self {
            client: root.or(bound),
            venue,
            instrument,
            unverified: venue_id.filter(|v| !child && Some(*v) != venue && bound.is_none()),
            group,
        })
    }

    async fn read(&self, http: &AlpacaHttpClient) -> anyhow::Result<Option<replacements::Chain>> {
        replacements::lookup(http, self.client, self.venue, None).await
    }

    /// Validates the entire response before binding any successor.
    fn confirm(
        &self,
        result: Option<replacements::Chain>,
        state: &mut OrderState,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<Option<BrokerOrder>> {
        let mut unverified = self.unverified;
        if let Some(chain) = &result {
            for (index, row) in chain.previous.iter().chain([&chain.current]).enumerate() {
                if unverified.is_some_and(|venue| row.id == venue.as_str()) {
                    unverified = None;
                }
                state.validate_query_row(row, self.client, self.instrument, index == 0)?;
            }
        }
        ensure!(
            unverified.is_none(),
            "Alpaca order lookup did not confirm the requested venue order {unverified:?}"
        );
        let Some(chain) = result else {
            return Ok(None);
        };
        if self.group.is_none()
            && chain.current.supported()
            && chain.current.confirmed_predecessor().is_some()
        {
            replacements::bind_rows(
                chain.previous.iter().chain([&chain.current]),
                state,
                emitter,
            )?;
        }
        Ok(Some(chain.current))
    }
}

async fn lookup_order(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    emitter: &ExecutionEventEmitter,
    client_id: Option<ClientOrderId>,
    venue_id: Option<VenueOrderId>,
    instrument: Option<InstrumentId>,
) -> anyhow::Result<Option<BrokerOrder>> {
    let (lookup, pending) = {
        let state = lock_state(state)?;
        let lookup = OrderLookup::resolve(&state, client_id, venue_id, instrument)?;
        let pending = lookup
            .client
            .filter(|_| lookup.group.is_none())
            .and_then(|id| {
                let (previous, alias) = state.pending_replacement(id)?;
                Some((id, previous, alias.to_owned()))
            });
        (lookup, pending)
    };
    if let Some((id, predecessor, alias)) = pending {
        return lookup_replacement(
            http,
            state,
            emitter,
            (id, predecessor, &alias),
            instrument,
            lookup.unverified,
        )
        .await
        .map(Some);
    }
    let result = lookup.read(http).await?;
    let mut state = lock_state(state)?;
    let order = lookup.confirm(result, &mut state, emitter)?;
    let Some((root, member)) = lookup.group else {
        return Ok(order);
    };
    let Some(order) = order else {
        ensure!(
            root == member,
            "Cannot identify Alpaca child {member}: group parent {root} was not found",
        );
        return Ok(None);
    };
    let child_target = venue_id
        .filter(|_| member != root)
        .map(|venue| (member, venue));
    state.bind_group_for(root, &order, child_target)?;
    state.replay_group_updates(emitter);
    if member == root {
        return Ok(Some(order));
    }
    let venue = state
        .venue_for(member)
        .with_context(|| format!("Alpaca group {root} has no confirmed venue ID for {member}"))?;
    let leg = order
        .legs
        .into_iter()
        .flatten()
        .find(|leg| leg.id == venue.as_str())
        .with_context(|| format!("Alpaca group {root} did not return child {venue}"))?;
    Ok(Some(leg))
}

async fn lookup_replacement(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    emitter: &ExecutionEventEmitter,
    (id, predecessor, alias): (ClientOrderId, VenueOrderId, &str),
    instrument: Option<InstrumentId>,
    unverified_venue: Option<VenueOrderId>,
) -> anyhow::Result<BrokerOrder> {
    let mut linked = None;
    let original = reports::find_order(http, None, Some(predecessor)).await?;
    let mut reportable = false;
    if let Some(row) = &original {
        lock_state(state)?.validate_query_row(row, Some(id), instrument, true)?;
        let status = orders::parse_order_status(&row.status)?;
        if row.replaced_by.is_none() && row.status != "replaced" && status.is_closed() {
            ensure!(
                unverified_venue.is_none_or(|v| v == predecessor),
                "Unconfirmed venue order for Alpaca replacement {id}"
            );
            return Ok(row.clone());
        }
        if let Some(link) = &row.replaced_by {
            ensure!(link != &row.id, "Alpaca order replacement points to itself");
            linked =
                reports::find_order(http, None, Some(VenueOrderId::new_checked(link)?)).await?;
        }
        if let Some(next) = &linked {
            ensure!(
                row.links_to(next),
                "Alpaca order {} does not confirm replacement {}",
                row.id,
                next.id
            );
        }
        reportable = !status.is_closed() || status == OrderStatus::Filled;
    }

    let matches_request = |row: &BrokerOrder| {
        row.matches_replacement(predecessor, alias) && row.id != predecessor.as_str()
    };
    let successor = match linked.filter(matches_request) {
        Some(row) => Some(row),
        None => reports::find_order(http, Some(alias), None)
            .await?
            .filter(matches_request),
    };
    ensure!(
        unverified_venue.is_none_or(
            |v| v == predecessor || successor.as_ref().is_some_and(|row| row.id == v.as_str())
        ),
        "Unconfirmed venue order for Alpaca replacement {id}"
    );
    if let Some(row) = successor {
        lock_state(state)?.validate_query_row(&row, Some(id), instrument, false)?;
        if let Some(previous) = &original {
            ensure!(
                previous.same_product_and_side(&row)
                    && previous
                        .replaced_by
                        .as_ref()
                        .is_none_or(|next| next == &row.id),
                "Conflicting Alpaca successor {} for predecessor {predecessor}",
                row.id
            );
        }
        if row.confirmed_predecessor().is_some() {
            return Ok(row);
        }
        if row.status == "rejected" {
            lock_state(state)?.reject_replacement(
                id,
                alias,
                "Alpaca order query found a rejected replacement",
                row.last_update_time()?,
                emitter,
            );
        }
    }
    original.filter(|_| reportable).with_context(|| {
        format!("Cannot confirm Alpaca replacement for {id} (predecessor {predecessor})")
    })
}

async fn apply_combo(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    emitter: &ExecutionEventEmitter,
    snapshot: &BrokerOrder,
    stream_time: Option<UnixNanos>,
    is_current: impl Fn() -> bool,
) -> anyhow::Result<bool> {
    let result = apply_combo_row(state, emitter, snapshot, stream_time, &is_current);
    match result {
        Err(e) if e.is::<combos::IncompleteFill>() => {
            complete_combo(
                http,
                state,
                emitter,
                snapshot.venue_id()?,
                stream_time,
                is_current,
                e,
            )
            .await
        }
        result => result,
    }
}

fn apply_combo_row(
    state: &Mutex<OrderState>,
    emitter: &ExecutionEventEmitter,
    parent: &BrokerOrder,
    stream_time: Option<UnixNanos>,
    is_current: impl Fn() -> bool,
) -> anyhow::Result<bool> {
    let mut state = lock_state(state)?;
    if !is_current() {
        return Ok(false);
    }
    state.apply_combo(parent, emitter, stream_time)?;
    Ok(true)
}

async fn complete_combo(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    emitter: &ExecutionEventEmitter,
    venue: VenueOrderId,
    stream_time: Option<UnixNanos>,
    is_current: impl Fn() -> bool,
    mut error: anyhow::Error,
) -> anyhow::Result<bool> {
    for attempt in 0..3 {
        if attempt != 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        if !is_current() {
            return Ok(false);
        }
        let response = reports::exact_order(http, venue).await;
        if !is_current() {
            return Ok(false);
        }
        let row = response?;
        if row.status == "filled" {
            match apply_combo_row(state, emitter, &row, stream_time, &is_current) {
                Err(e) if e.is::<combos::IncompleteFill>() => error = e,
                result => return result,
            }
        }
    }
    Err(error)
}

fn lock_state(state: &Mutex<OrderState>) -> anyhow::Result<MutexGuard<'_, OrderState>> {
    state
        .lock()
        .map_err(|_| anyhow::anyhow!("Alpaca order state lock is poisoned"))
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

fn deny_cancel(emitter: &ExecutionEventEmitter, order: &OrderAny, command_id: UUID4, reason: &str) {
    emitter.emit_order_cancel_denied(order, reason, now(), Some(command_id));
}

fn classify(error: &anyhow::Error) -> CommandFailure {
    if let Some(local) = error.downcast_ref::<RateLimited>() {
        return CommandFailure::not_sent(local.to_string());
    }

    if let Some(error) = error.downcast_ref::<AlpacaApiError>()
        && matches!(error.status, 400 | 401 | 403 | 422)
    {
        // A duplicate identifier can be evidence that an earlier submit succeeded.
        if error.status == 422
            && error.message.contains("client_order_id")
            && error.message.contains("unique")
        {
            return CommandFailure::ambiguous(error.to_string());
        }
        return CommandFailure::venue_rejected(error.strategy_reason());
    }
    CommandFailure::ambiguous(error.to_string())
}

#[derive(Debug, Deserialize)]
#[serde(tag = "stream", content = "data", rename_all = "snake_case")]
enum PrivateMessage {
    Authorization { status: String },
    Listening { streams: Vec<String> },
    TradeUpdates(Box<TradeUpdate>),
}

impl Handshake for AlpacaCredentials {
    async fn exchange(
        &self,
        socket: &WebSocketClient,
        rx: &mut StreamReceiver,
        epoch: u64,
    ) -> anyhow::Result<()> {
        let auth = json!({"action":"auth","key":self.key(),"secret":self.secret()});
        socket
            .send_text_on_connection(auth.to_string(), None, epoch)
            .await
            .map_err(|_| RetryHandshake::Interrupted)?;
        match receive_handshake(rx, epoch).await? {
            PrivateMessage::Authorization { status } if status == "authorized" => {}
            _ => anyhow::bail!("Alpaca private WebSocket rejected authentication"),
        }

        let listen = json!({"action":"listen","data":{"streams":["trade_updates"]}});
        socket
            .send_text_on_connection(listen.to_string(), None, epoch)
            .await
            .map_err(|_| RetryHandshake::Interrupted)?;
        match receive_handshake(rx, epoch).await? {
            PrivateMessage::Listening { streams }
                if streams.iter().any(|stream| stream == "trade_updates") =>
            {
                Ok(())
            }
            _ => anyhow::bail!("Alpaca private WebSocket did not confirm trade_updates"),
        }
    }
}

async fn receive_handshake(rx: &mut StreamReceiver, epoch: u64) -> anyhow::Result<PrivateMessage> {
    serde_json::from_slice(handshake_frame(rx, epoch).await?.as_bytes())
        .map_err(|_| anyhow::anyhow!("Invalid Alpaca private handshake response"))
}

#[derive(Clone, Copy, Debug)]
struct RecoveryAttempt {
    epoch: u64,
    deadline: Instant,
    rate_limited: bool,
}

impl RecoveryAttempt {
    fn new(epoch: u64) -> Self {
        Self {
            epoch,
            deadline: Instant::now(),
            rate_limited: false,
        }
    }

    fn schedule_retry(
        &mut self,
        error: &anyhow::Error,
        backoff: Duration,
        now: Timestamp,
    ) -> Duration {
        let broker_delay = broker_rate_limit_delay(error, now);

        // Paper can replenish quota before Reset. Allow one ordinary backoff per streak.
        let start = Instant::now();
        self.deadline = start + backoff;
        if let Some(local) = error.downcast_ref::<RateLimited>() {
            self.deadline = self.deadline.max(local.retry_at);
        } else if self.rate_limited
            && let Some(remaining) = broker_delay
            && let Some(reset_deadline) = start.checked_add(remaining)
        {
            self.deadline = self.deadline.max(reset_deadline);
        }
        self.rate_limited = broker_delay.is_some();
        self.deadline - start
    }
}

#[derive(Debug)]
struct StreamTask {
    session: Arc<Session>,
    http: AlpacaHttpClient,
    emitter: ExecutionEventEmitter,
    account_type: AccountType,
    state: Arc<Mutex<OrderState>>,
    accounts: Arc<AccountSnapshots>,
}

impl StreamTask {
    async fn run(
        self: Arc<Self>,
        mut rx: StreamReceiver,
        last_seen: UnixNanos,
        settlement: watch::Sender<u64>,
        shutdown: CancellationToken,
    ) {
        let (dirty_tx, dirty_rx) = mpsc::channel(1);
        let result = tokio::select! {
            biased;
            () = shutdown.cancelled() => Ok(()),
            result = self.run_session(&mut rx, last_seen, &dirty_tx, &settlement) => result,
            result = self.refresh_on_orders(dirty_rx) => result,
        };
        self.session.finish(&result).await;
        if let Err(error) = result {
            log::error!("Alpaca trade_updates failed: {error:#}");
        }
    }
}

fn recovery_backoff() -> anyhow::Result<ExponentialBackoff> {
    ExponentialBackoff::new(
        Duration::from_secs(1),
        Duration::from_secs(30),
        2.0,
        250,
        false,
    )
}

fn retryable_recovery_error(error: &anyhow::Error) -> bool {
    error.is::<RateLimited>()
        || matches!(
            error.downcast_ref::<HttpClientError>(),
            Some(HttpClientError::TransportError(_) | HttpClientError::TimeoutError(_))
        )
        || error
            .downcast_ref::<AlpacaApiError>()
            .is_some_and(|e| matches!(e.status, 408 | 429 | 500..=599))
}

async fn order_fills(
    http: &AlpacaHttpClient,
    report: &OrderStatusReport,
    venue: VenueOrderId,
) -> anyhow::Result<(Vec<FillReport>, Option<FillProgress>)> {
    let mut latest = None;
    let fills = reports::fills(http, Some(venue), None, None)
        .await?
        .into_iter()
        .map(|activity| {
            let fill =
                activity.to_report(report.account_id, report.client_order_id, report.ts_init)?;
            ensure!(
                fill.venue_order_id == venue
                    && fill.instrument_id == report.instrument_id
                    && Some(fill.order_side) == report.order_side,
                "Alpaca fill {} conflicts with order {venue}",
                activity.id,
            );

            // Only executions on the current UUID can advance its order report
            if venue == report.venue_order_id {
                latest = latest.max(Some(activity.progress()));
            }
            Ok(fill)
        })
        .collect::<anyhow::Result<_>>()?;
    Ok((fills, latest))
}

async fn collect_fill_reports(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    account_id: AccountId,
    cmd: &GenerateFillReports,
) -> anyhow::Result<Vec<FillReport>> {
    let mut fills = reports::fills(http, cmd.venue_order_id, cmd.start, cmd.end).await?;
    fills.retain(|fill| {
        cmd.instrument_id
            .is_none_or(|id| id.symbol.as_str() == fill.symbol)
            && cmd
                .venue_order_id
                .is_none_or(|id| id.as_str() == fill.order_id)
    });

    let targeted = cmd.venue_order_id.is_some();
    let mut supported_by_order = HashMap::new();
    let mut result = Vec::with_capacity(fills.len());

    for fill in fills {
        let venue_id = VenueOrderId::new_checked(&fill.order_id)?;
        let supported = match supported_by_order.entry(venue_id) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                let supported = supports_order_fills(http, state, venue_id, targeted).await?;
                *entry.insert(supported)
            }
        };

        if supported {
            result.push(fill.to_report(account_id, None, now())?);
        }
    }
    Ok(result)
}

async fn supports_order_fills(
    http: &AlpacaHttpClient,
    state: &Mutex<OrderState>,
    venue_id: VenueOrderId,
    targeted: bool,
) -> anyhow::Result<bool> {
    if lock_state(state)?.client_for(venue_id).is_some() {
        return Ok(true);
    }

    let order = reports::exact_order(http, venue_id).await?;
    let state = lock_state(state)?;
    state.ensure_group_resolved(&order)?;
    state.resolve_order(&order, None)?;

    // A position sweep dispatches each execution in isolation. Import a new
    // notional order with its fills first so no synthetic order is created.
    Ok(order.supported() && (targeted || !order.is_notional()))
}

fn finish_fill_reports(
    state: &Mutex<OrderState>,
    mut reports: Vec<FillReport>,
) -> anyhow::Result<Vec<FillReport>> {
    // The private stream can bind an order after collection and before the node accepts the reports
    let state = lock_state(state)?;

    for report in &mut reports {
        report.client_order_id = state.client_for(report.venue_order_id);
    }
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::cache::Cache;
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        identifiers::TraderId,
        instruments::stubs::option_contract_appl,
        orders::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::stock("AAPL261204C00250000", AssetClass::Equity)]
    #[case::etf("SPY261204C00700000", AssetClass::Equity)]
    #[case::index("SPX261218C06800000", AssetClass::Index)]
    #[case::weekly_index("SPXW261204C06800000", AssetClass::Index)]
    fn uses_the_same_default_intent_for_single_leg_options(
        #[case] symbol: &str,
        #[case] asset_class: AssetClass,
    ) {
        let id = crate::provider::instrument_id(symbol).unwrap();
        let mut instrument = option_contract_appl();
        instrument.id = id;
        instrument.raw_symbol = id.symbol;
        instrument.asset_class = asset_class;

        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(instrument.into())
            .unwrap();
        let index = InstrumentId::from("SPX.ALPACA");
        cache
            .borrow_mut()
            .add_instrument(crate::provider::index_instrument(index, 0.into()).unwrap())
            .unwrap();
        let config = AlpacaExecutionClientConfig::builder()
            .api_key("fixture-key".into())
            .api_secret("fixture-secret".into())
            .build();
        let core = ExecutionClientCore::new(
            TraderId::from("TEST-001"),
            ClientId::from("ALPACA"),
            *ALPACA,
            OmsType::Netting,
            config.account_id,
            config.account_type,
            Some(Currency::USD()),
            cache,
        );
        let client = AlpacaExecutionClient::new(core, &config).unwrap();
        client.validate_order_instrument(id).unwrap();
        assert!(client.validate_order_instrument(index).is_err());
        let limit = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .side(OrderSide::Buy)
            .price(Price::from("1.00"))
            .quantity(Quantity::from(1))
            .time_in_force(TimeInForce::Day)
            .build();
        let extended = Params::new([("extended_hours".to_owned(), true.into())].into());
        assert_eq!(
            client.submit_request(&limit, Some(&extended)).is_ok(),
            asset_class == AssetClass::Equity,
        );
        for (side, close_intent) in [
            (OrderSide::Buy, "buy_to_close"),
            (OrderSide::Sell, "sell_to_close"),
        ] {
            let request = |reduce_only| {
                let order = OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(id)
                    .side(side)
                    .price(Price::from("1.00"))
                    .quantity(Quantity::from(1))
                    .time_in_force(TimeInForce::Day)
                    .reduce_only(reduce_only)
                    .build();
                client.submit_request(&order, None).unwrap()
            };
            assert!(request(false).get("position_intent").is_none());
            assert_eq!(request(true)["position_intent"], close_intent);
        }
    }

    #[rstest]
    #[case(422, "insufficient buying power", true)]
    #[case(422, "client_order_id must be unique", false)]
    #[case(422, &format!("{} client_order_id must be unique", "x".repeat(256)), false)]
    #[case(404, "order not found", false)]
    #[case(429, "request limit exceeded", false)]
    #[case(500, "internal server error", false)]
    fn classifies_only_definitive_order_command_rejections(
        #[case] status: u16,
        #[case] message: &str,
        #[case] definitive: bool,
    ) {
        let error = AlpacaApiError {
            status,
            code: None,
            rate_limit_reset: None,
            message: message.to_string(),
        }
        .into();
        assert_eq!(
            matches!(classify(&error), CommandFailure::VenueRejected(_)),
            definitive
        );
    }

    #[tokio::test(start_paused = true)]
    async fn local_limit_schedules_recovery_at_the_first_available_slot() {
        let retry_at = Instant::now() + Duration::from_secs(20);
        let error = anyhow::Error::new(RateLimited { retry_at }).context("Reading Alpaca fills");
        let mut attempt = RecoveryAttempt::new(1);
        assert!(retryable_recovery_error(&error));
        attempt.schedule_retry(&error, Duration::from_secs(1), Timestamp::now());
        assert_eq!(attempt.deadline, retry_at);
        assert!(!attempt.rate_limited);
    }

    #[rstest]
    #[case::future(Some(160), 60)]
    #[case::shorter_than_backoff(Some(101), 2)]
    #[case::expired(Some(99), 2)]
    #[case::missing(None, 2)]
    fn recovery_backoff_uses_reset_only_for_consecutive_throttled_rounds(
        #[case] reset: Option<i64>,
        #[case] expected_secs: u64,
    ) {
        let now = Timestamp::from_second(100).unwrap();
        let throttled = AlpacaApiError {
            status: 429,
            code: Some(42_910_000),
            rate_limit_reset: reset.map(|s| Timestamp::from_second(s).unwrap()),
            message: "rate limit exceeded".to_owned(),
        }
        .into();
        let unavailable = AlpacaApiError {
            status: 503,
            code: None,
            rate_limit_reset: None,
            message: "service unavailable".to_owned(),
        }
        .into();
        let first = Duration::from_millis(1125);
        let next = Duration::from_secs(2);
        let mut attempt = RecoveryAttempt::new(1);
        assert_eq!(attempt.schedule_retry(&throttled, first, now), first);
        assert_eq!(
            attempt.schedule_retry(&throttled, next, now),
            Duration::from_secs(expected_secs)
        );
        assert_eq!(attempt.schedule_retry(&unavailable, next, now), next);
        assert_eq!(attempt.schedule_retry(&throttled, next, now), next);
        assert_eq!(
            RecoveryAttempt::new(2).schedule_retry(&throttled, next, now),
            next
        );
    }

    #[rstest]
    fn accepts_paper_binary_json_authorization() {
        let frame = nautilus_network::Message::binary(
            br#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#
                .as_slice(),
        );
        assert!(matches!(
            serde_json::from_slice::<PrivateMessage>(frame.as_bytes()).unwrap(),
            PrivateMessage::Authorization { status } if status == "authorized"
        ));
    }
}
