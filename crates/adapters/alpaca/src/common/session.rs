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

//! Authentication and readiness of a single Alpaca WebSocket connection.

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, ensure};
use nautilus_live::SocketControl;
use nautilus_network::{
    Message, RECONNECTED,
    mode::ConnectionMode,
    websocket::{WebSocketClient, WebSocketConfig},
};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};

pub(crate) type StreamReceiver = mpsc::UnboundedReceiver<(u64, Message)>;
const HEARTBEAT_INTERVAL_SECS: u64 = 30;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub(crate) enum RetryHandshake {
    #[error("Alpaca authentication timed out")]
    Timeout,
    #[error("Alpaca WebSocket handshake send interrupted")]
    Interrupted,
    #[error("Alpaca authentication temporarily rejected (code {0})")]
    Rejected(u16),
}

pub(crate) trait Handshake: Sync {
    fn exchange(
        &self,
        socket: &WebSocketClient,
        rx: &mut StreamReceiver,
        epoch: u64,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;
}

#[derive(Debug)]
pub(crate) struct Session {
    pub(crate) socket: WebSocketClient,
    control: SocketControl,
    ready_epoch: AtomicU64,
    failure: OnceLock<String>,
}

impl Session {
    pub(crate) async fn connect(
        url: String,
        headers: Vec<(String, String)>,
        proxy_url: Option<&str>,
        control: SocketControl,
    ) -> anyhow::Result<(Arc<Self>, StreamReceiver)> {
        let config = WebSocketConfig::builder()
            .url(url)
            .headers(headers)
            .maybe_proxy_url(proxy_url.map(str::to_owned))
            .heartbeat_interval_secs(HEARTBEAT_INTERVAL_SECS)
            .build()?;
        let (tx, rx) = mpsc::unbounded_channel();
        let socket = WebSocketClient::epoch_builder()
            .config(config)
            .state_sink(control.sink())
            .epoch_handler(Arc::new(move |epoch, frame| {
                let _ = tx.send((epoch, frame));
            }))
            .connect()
            .await
            .map_err(|error| anyhow::anyhow!(error.redacted_message()))?;
        let handle = socket.reconnect_handle();
        control.register(move || handle.request_reconnect());

        Ok((
            Arc::new(Self {
                socket,
                control,
                ready_epoch: AtomicU64::new(u64::MAX),
                failure: OnceLock::new(),
            }),
            rx,
        ))
    }

    pub(crate) fn is_open(&self) -> bool {
        matches!(
            self.socket.connection_mode(),
            ConnectionMode::Active | ConnectionMode::Reconnect
        )
    }

    pub(crate) fn is_current(&self, epoch: u64) -> bool {
        self.socket.is_active() && self.socket.connection_epoch() == epoch
    }

    pub(crate) fn mark_ready(&self, epoch: u64) {
        self.ready_epoch.store(epoch, Ordering::Release);
    }

    pub(crate) fn is_ready_for(&self, epoch: u64) -> bool {
        self.ready_epoch.load(Ordering::Acquire) == epoch && self.is_current(epoch)
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.is_current(self.ready_epoch.load(Ordering::Acquire))
    }

    pub(crate) fn check_ready(&self) -> anyhow::Result<bool> {
        if let Some(reason) = self.failure.get() {
            anyhow::bail!("{reason}");
        }
        ensure!(self.is_open(), "Alpaca WebSocket closed");
        Ok(self.is_ready())
    }

    pub(crate) fn stop(&self) {
        self.control.deregister();
        self.mark_ready(u64::MAX);
    }

    pub(crate) async fn disconnect(&self) {
        self.stop();
        self.socket.disconnect().await;
    }

    pub(crate) async fn finish(&self, result: &anyhow::Result<()>) {
        if let Err(error) = result {
            let _ = self.failure.set(format!("{error:#}"));
        }
        self.disconnect().await;
    }

    pub(crate) async fn initial_handshake(
        &self,
        rx: &mut StreamReceiver,
        protocol: &impl Handshake,
    ) -> anyhow::Result<u64> {
        let result = timeout(CONNECT_TIMEOUT, self.authenticate(rx, protocol))
            .await
            .context("Alpaca WebSocket connection timed out")
            .and_then(|r| r);
        if result.is_err() {
            self.disconnect().await;
        }
        result
    }

    pub(crate) async fn authenticate(
        &self,
        rx: &mut StreamReceiver,
        protocol: &impl Handshake,
    ) -> anyhow::Result<u64> {
        let mut epoch = self.socket.connection_epoch();
        loop {
            let result = timeout(
                HANDSHAKE_TIMEOUT,
                protocol.exchange(&self.socket, rx, epoch),
            )
            .await;
            if self.socket.connection_epoch() == epoch {
                match result {
                    Ok(Ok(())) if self.is_current(epoch) => return Ok(epoch),
                    Ok(Err(error)) if !error.is::<RetryHandshake>() => return Err(error),
                    _ => {}
                }
                if self.is_current(epoch) {
                    let _ = self.socket.request_reconnect();
                }
                // Only the transport controller replaces sockets and applies reconnect backoff.
                while self.socket.connection_epoch() == epoch {
                    let (next, _) = rx
                        .recv()
                        .await
                        .context("Alpaca WebSocket closed during reconnect")?;
                    if next > epoch {
                        break;
                    }
                }
            }
            epoch = self.socket.connection_epoch();
        }
    }
}

/// Waits only during connect, including when an existing session is recovering.
pub(crate) async fn wait_ready(
    mut ready: impl FnMut() -> anyhow::Result<bool>,
) -> anyhow::Result<()> {
    timeout(CONNECT_TIMEOUT, async {
        while !ready()? {
            sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    })
    .await
    .context("Timed out waiting for the current Alpaca session to become ready")?
}

pub(crate) async fn handshake_frame(
    rx: &mut StreamReceiver,
    epoch: u64,
) -> anyhow::Result<Message> {
    while let Some((source, frame)) = rx.recv().await {
        ensure!(source <= epoch, "Alpaca WebSocket changed during handshake");
        if source == epoch && !frame.is_control() && frame.as_text() != Some(RECONNECTED) {
            return Ok(frame);
        }
    }
    anyhow::bail!("Alpaca WebSocket closed during handshake")
}
