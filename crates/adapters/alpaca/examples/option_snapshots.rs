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

//! Read-only JSON snapshots using Paper credentials. Defaults to the OPRA feed.

use anyhow::{Result, bail};
use nautilus_alpaca::{
    common::enums::AlpacaOptionFeed, config::AlpacaDataClientConfig, request_option_chain_snapshot,
    request_option_snapshots,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (feed, args) = match args.split_first() {
        Some((flag, rest)) if flag == "--indicative" => (AlpacaOptionFeed::Indicative, rest),
        _ => (AlpacaOptionFeed::Opra, args.as_slice()),
    };
    let config = AlpacaDataClientConfig::builder()
        .option_feed(feed)
        .maybe_proxy_url(std::env::var("ALPACA_SMOKE_PROXY_URL").ok().map(Into::into))
        .build();
    let rows = match args {
        [flag, underlying, date, root @ ..] if flag == "--chain" && root.len() <= 1 => {
            request_option_chain_snapshot(
                &config,
                underlying,
                root.first().map(String::as_str),
                Some(date),
            )
            .await?
        }
        [flag, symbols @ ..] if flag == "--contracts" => {
            request_option_snapshots(&config, symbols).await?
        }
        _ => bail!(
            "Expected [--indicative] --chain UNDERLYING YYYY-MM-DD [ROOT] or --contracts OCC [OCC ...]"
        ),
    };
    println!("{}", serde_json::to_string(&rows)?);
    Ok(())
}
