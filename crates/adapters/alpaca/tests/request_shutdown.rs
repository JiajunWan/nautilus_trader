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

//! Request admission and shutdown on a single runtime worker.

use nautilus_alpaca::{config::AlpacaDataClientConfig, data::AlpacaDataClient};
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::set_data_event_sender, set_runtime},
    messages::{DataEvent, data::RequestInstrument},
};
use nautilus_core::UUID4;
use nautilus_model::identifiers::InstrumentId;
use tokio::{runtime::Builder, sync::mpsc};

#[tokio::test]
async fn dropping_client_settles_requests_before_their_first_poll() {
    set_runtime(
        Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
    )
    .unwrap();
    // The only worker runs this entire block without yielding to either HTTP task.
    get_runtime()
        .spawn(async {
            let (tx, mut events) = mpsc::unbounded_channel();
            set_data_event_sender(tx);
            let cfg = AlpacaDataClientConfig::builder()
                .api_key("test".into())
                .api_secret("test".into())
                .base_url_http_trading("http://127.0.0.1:1".to_owned())
                .build();
            let client = AlpacaDataClient::new("ALPACA".into(), &cfg).unwrap();
            let ids = [UUID4::new(), UUID4::new()];
            for id in ids {
                client
                    .request_instrument(RequestInstrument::new(
                        InstrumentId::from("SPY.ALPACA"),
                        None,
                        None,
                        None,
                        id,
                        0.into(),
                        None,
                    ))
                    .unwrap();
            }
            drop(client);
            for id in ids {
                let Ok(DataEvent::RequestFailed(failure)) = events.try_recv() else {
                    panic!("expected an immediate cancellation");
                };
                assert_eq!(failure.request_id, id);
                assert!(failure.response.is_none());
                assert_eq!(failure.reason, "Alpaca data client stopped");
            }
            assert!(events.try_recv().is_err());
        })
        .await
        .unwrap();
}
