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

use anyhow::{Result, ensure};
use url::{Host, Url};

use super::enums::AlpacaEnvironment;

pub(crate) const MARKET_HTTP_URL: &str = "https://data.alpaca.markets";
pub(crate) const MARKET_WS_ORIGIN: &str = "wss://stream.data.alpaca.markets";

pub(crate) const fn trading_http_url(environment: AlpacaEnvironment) -> &'static str {
    match environment {
        AlpacaEnvironment::Paper => "https://paper-api.alpaca.markets",
        AlpacaEnvironment::Live => "https://api.alpaca.markets",
    }
}

pub(crate) const fn private_ws_url(environment: AlpacaEnvironment) -> &'static str {
    match environment {
        AlpacaEnvironment::Paper => "wss://paper-api.alpaca.markets/stream",
        AlpacaEnvironment::Live => "wss://api.alpaca.markets/stream",
    }
}

/// Parses the destination once, before either transport receives credentials.
pub(crate) fn credential_endpoint(
    field: &str,
    raw: &str,
    tls_scheme: &str,
    trading: Option<AlpacaEnvironment>,
    has_proxy: bool,
) -> Result<Url> {
    let url = Url::parse(raw)
        .ok()
        .filter(|url| url.has_host() && url.username().is_empty() && url.password().is_none())
        .filter(|url| url.fragment().is_none())
        .ok_or_else(|| anyhow::anyhow!("Invalid Alpaca {field}"))?;
    if url.scheme() != tls_scheme {
        ensure!(
            matches!(
                (tls_scheme, url.scheme()),
                ("https", "http") | ("wss", "ws")
            ) && is_canonical_loopback(raw, &url),
            "Alpaca {field} requires {tls_scheme} or a canonical loopback IP",
        );
        ensure!(
            !has_proxy,
            "Alpaca {field} requires a direct connection for plaintext loopback"
        );
    }

    if let Some(environment) = trading {
        let opposite_host = match environment {
            AlpacaEnvironment::Paper => "api.alpaca.markets",
            AlpacaEnvironment::Live => "paper-api.alpaca.markets",
        };
        ensure!(
            url.host_str().map(|host| host.trim_end_matches('.')) != Some(opposite_host),
            "Alpaca {field} points to the opposite trading environment (expected {environment:?})",
        );
    }
    Ok(url)
}

fn is_canonical_loopback(raw: &str, url: &Url) -> bool {
    let loopback = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    // URL parsing normalizes numeric hosts. Only the literal loopback spelling is eligible.
    let Some((scheme, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    loopback
        && scheme.eq_ignore_ascii_case(url.scheme())
        && url.host_str().is_some_and(|host| {
            authority == host
                || authority.rsplit_once(':').is_some_and(|(raw_host, port)| {
                    raw_host == host
                        && !port.is_empty()
                        && port.bytes().all(|byte| byte.is_ascii_digit())
                })
        })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("https", "https://gateway.example/alpaca", true, true)]
    #[case("wss", "wss://gateway.example/private?token=fixture", true, true)]
    #[case("https", "http://127.20.0.1:8000/gateway", false, true)]
    #[case("wss", "ws://[::1]:8000/stream", false, true)]
    #[case("https", "http://[::1]/", true, false)]
    #[case("wss", "ws://127.0.0.1/stream", true, false)]
    #[case("https", "http://localhost/", false, false)]
    #[case("wss", "ws://127.1/", false, false)]
    #[case("https", "http://[0:0:0:0:0:0:0:1]/", false, false)]
    #[case("https", "http://127.0.0.1.example/", false, false)]
    #[case("https", "ws://127.0.0.1", false, false)]
    #[case("wss", "https://gateway.example", false, false)]
    fn credential_transports(
        #[case] scheme: &str,
        #[case] raw: &str,
        #[case] proxy: bool,
        #[case] allowed: bool,
    ) {
        assert_eq!(
            credential_endpoint("endpoint", raw, scheme, None, proxy).is_ok(),
            allowed
        );
    }
}
