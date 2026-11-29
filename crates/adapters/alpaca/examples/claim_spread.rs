// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Start an empty Paper node, claim a working vertical and cancel the specified broker UUID.

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use nautilus_alpaca::{
    common::ALPACA_VENUE, config::AlpacaExecutionClientConfig,
    factories::AlpacaExecutionClientFactory,
};
use nautilus_common::actor::DataActor;
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::LiveNodeConfig,
    node::{LiveNode, LiveNodeHandle},
};
use nautilus_model::{
    enums::OrderStatus,
    events::{OrderCanceled, OrderFilled},
    identifiers::{
        ClientOrderId, InstrumentId, StrategyId, Symbol, VenueOrderId, new_generic_spread_id,
    },
    orders::{Order, OrderAny},
};
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};

#[derive(Debug)]
struct ClaimSpread {
    core: StrategyCore,
    spread: InstrumentId,
    client: ClientOrderId,
    venue: VenueOrderId,
    handle: LiveNodeHandle,
}

nautilus_strategy!(ClaimSpread, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        Some(vec![self.spread])
    }
    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        if event.client_order_id == self.client {
            self.handle.stop();
        }
    }
    fn on_order_filled(&mut self, event: &OrderFilled) {
        if event.client_order_id == self.client {
            self.handle.stop();
        }
    }
});

impl DataActor for ClaimSpread {
    fn on_start(&mut self) -> Result<()> {
        let order = self
            .cache()
            .order(&self.client)
            .context("Expected Paper parent was not recovered")?;
        ensure!(
            order.instrument_id() == self.spread
                && order.venue_order_id() == Some(self.venue)
                && Some(order.strategy_id()) == self.strategy_id(),
            "Recovered Paper parent identity, ownership or status differs"
        );
        match order.status() {
            OrderStatus::Accepted => self.cancel_order(self.client, None, None),
            OrderStatus::Canceled | OrderStatus::Filled => {
                self.handle.stop();
                Ok(())
            }
            status => anyhow::bail!("Unexpected recovered Paper parent status {status}"),
        }
    }
}

fn build_node(
    config: AlpacaExecutionClientConfig,
    spread: InstrumentId,
    client: ClientOrderId,
    venue: VenueOrderId,
) -> Result<LiveNode> {
    let mut node = LiveNodeBuilder::from_config(LiveNodeConfig {
        delay_post_stop: Duration::ZERO,
        ..Default::default()
    })?
    .with_reconciliation_lookback_mins(5)
    .add_exec_client(
        Some("ALPACA".into()),
        Box::new(AlpacaExecutionClientFactory),
        Box::new(config),
    )?
    .build()?;
    node.add_strategy(ClaimSpread {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from("CLAIM-001")),
            ..Default::default()
        }),
        spread,
        client,
        venue,
        handle: node.handle(),
    })?;
    Ok(node)
}

async fn claim(
    node: &mut LiveNode,
    client: ClientOrderId,
    venue: VenueOrderId,
) -> Result<OrderAny> {
    tokio::time::timeout(Duration::from_secs(90), node.run()).await??;
    let order = node
        .kernel()
        .cache()
        .borrow()
        .order(&client)
        .context("Missing recovered Paper order")?
        .clone();
    ensure!(
        order.venue_order_id() == Some(venue)
            && matches!(order.status(), OrderStatus::Canceled | OrderStatus::Filled),
        "Expected terminal Paper parent"
    );
    Ok(order)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [client, venue, long, short] = args.as_slice() else {
        anyhow::bail!("Expected TEST_CLIENT_ID BROKER_UUID POSITIVE_LEG_OCC NEGATIVE_LEG_OCC");
    };
    let id = |symbol: &str| -> Result<_> {
        Ok(InstrumentId::new(
            Symbol::new_checked(symbol)?,
            *ALPACA_VENUE,
        ))
    };
    let spread = new_generic_spread_id(&[(id(long)?, 1), (id(short)?, -1)])?;
    let relay = std::env::var("ALPACA_SMOKE_WS_PORT")
        .ok()
        .map(|s| s.parse::<u16>())
        .transpose()?;
    let config = AlpacaExecutionClientConfig::builder()
        .maybe_proxy_url(std::env::var("ALPACA_SMOKE_PROXY_URL").ok().map(Into::into))
        .maybe_base_url_ws_private(relay.map(|p| format!("ws://127.0.0.1:{p}/stream")))
        .build();
    let client = ClientOrderId::new_checked(client)?;
    let venue = VenueOrderId::new_checked(venue)?;
    let mut node = build_node(config, spread, client, venue)?;
    let order = claim(&mut node, client, venue).await?;
    println!(
        "{} {} {} {} {}",
        order.client_order_id(),
        venue,
        order.strategy_id(),
        order.instrument_id(),
        order.status()
    );
    Ok(())
}

#[cfg(test)]
#[path = "claim_spread/tests.rs"]
mod tests;
