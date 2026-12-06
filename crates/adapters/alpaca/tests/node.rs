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

use nautilus_alpaca::{
    config::AlpacaExecutionClientConfig, factories::AlpacaExecutionClientFactory,
};
use nautilus_common::enums::Environment;
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, SubmissionRecoveryPolicy},
};
use nautilus_model::identifiers::TraderId;
use rstest::rstest;

#[rstest]
fn live_node_requires_retention_with_alpaca_execution() {
    for (policy, enabled, succeeds) in [
        (None, true, true),
        (Some(SubmissionRecoveryPolicy::RetainUnresolved), true, true),
        (Some(SubmissionRecoveryPolicy::ResolveLocally), true, false),
        (Some(SubmissionRecoveryPolicy::ResolveLocally), false, true),
    ] {
        let mut builder =
            LiveNodeBuilder::new(TraderId::from("TRADER-001"), Environment::Live).unwrap();
        if let Some(policy) = policy {
            builder = builder.with_exec_engine_config(
                LiveExecutionEngineConfig::builder()
                    .submission_recovery_policy(policy)
                    .build(),
            );
        }
        if enabled {
            let config = AlpacaExecutionClientConfig::builder()
                .api_key("fixture".into())
                .api_secret("fixture".into())
                .build();
            builder = builder
                .add_exec_client(
                    Some("ALPACA-EXEC".into()),
                    Box::new(AlpacaExecutionClientFactory),
                    Box::new(config),
                )
                .unwrap();
        }
        if succeeds {
            drop(builder.build().unwrap());
        } else {
            let error = builder
                .build()
                .err()
                .expect("Expected policy validation to fail");
            assert_eq!(
                error.to_string(),
                "Execution client 'ALPACA-EXEC' requires submission_recovery_policy=RetainUnresolved, configured ResolveLocally"
            );
        }
    }
}
