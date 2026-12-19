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

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt,
    sync::Arc,
};

use anyhow::Context;
use jiff::{
    Timestamp,
    civil::{Date, Time},
};
use nautilus_core::string::secret::{REDACTED, SecretString};
use nautilus_network::http::{HttpClient, HttpRedirectPolicy, HttpResponse, Method};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::Mutex;
use url::Url;

use crate::{
    common::{credential::AlpacaCredentials, with_broker_code},
    config::{AlpacaDataClientConfig, AlpacaExecutionClientConfig},
    option_provider::{OptionCatalogEntry, load_option_catalog},
};

const RATE_LIMIT_RESET: &str = "x-ratelimit-reset";
const STRATEGY_REASON_MAX_CHARS: usize = 256;

/// Tokens followed during one HTTP query. Token values are opaque and stay out of diagnostics.
#[derive(Clone, Debug, Default)]
pub(crate) struct PageTokens(HashSet<String>);

impl PageTokens {
    pub(crate) fn check(&mut self, token: &str, resource: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.0.insert(token.to_owned()),
            "Alpaca {resource} pagination repeated a token"
        );
        Ok(())
    }
}

/// Discovers active option contracts for an exact underlying, including unrecognized series.
///
/// Pass ISO expiry dates to override Alpaca's default near-term window. This read-only
/// request uses Trading API credentials and requires no market data connection.
///
/// In Python, awaiting the result returns a list of dictionaries. Each contains the
/// broker contract fields, `expiration_session`, `instrument_status`, and `specification_source`.
///
/// # Errors
///
/// Returns an error if the filters or credentials are invalid, a request fails, a page token
/// repeats, or a contract falls outside the requested underlying or root. In Python, awaiting
/// the result raises `RuntimeError` for these failures.
pub async fn request_option_catalog(
    config: &AlpacaDataClientConfig,
    underlying: &str,
    root: Option<&str>,
    expiration_date_gte: Option<&str>,
    expiration_date_lte: Option<&str>,
) -> anyhow::Result<Vec<OptionCatalogEntry>> {
    let http = AlpacaHttpClient::for_trading_data(config)?;
    load_option_catalog(
        &http,
        underlying,
        root,
        expiration_date_gte,
        expiration_date_lte,
    )
    .await
}

#[derive(Debug, thiserror::Error)]
pub(crate) struct AlpacaApiError {
    pub(crate) status: u16,
    pub(crate) code: Option<u64>,
    pub(crate) rate_limit_reset: Option<Timestamp>,
    pub(crate) message: String,
}

impl fmt::Display for AlpacaApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Alpaca HTTP {}", self.status)?;

        if !self.message.is_empty() {
            write!(f, ": {}", self.message)?;
        } else if let Some(code) = self.code {
            write!(f, " (code {code})")?;
        }

        Ok(())
    }
}

impl AlpacaApiError {
    /// Formats the redacted broker message after the command outcome is known.
    pub(crate) fn strategy_reason(&self) -> String {
        let mut reason: String = self
            .message
            .split(|c: char| c.is_whitespace() || c.is_control())
            .filter(|word| !word.is_empty())
            .flat_map(|word| word.chars().chain([' ']))
            .take(STRATEGY_REASON_MAX_CHARS)
            .collect();

        if reason.ends_with(' ') {
            reason.pop();
        }

        if reason.is_empty() {
            return with_broker_code("Order command rejected", self.code);
        }

        reason
    }
}

#[derive(Deserialize)]
struct ErrorResponse {
    code: Option<u64>,
    message: Option<String>,
}

#[derive(Clone)]
pub(crate) struct AlpacaHttpClient {
    client: HttpClient,
    base_url: String,
    credentials: Arc<AlpacaCredentials>,
    market_closes: Arc<Mutex<BTreeMap<Date, Time>>>,
}

impl fmt::Debug for AlpacaHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(AlpacaHttpClient))
            .finish_non_exhaustive()
    }
}

impl AlpacaHttpClient {
    pub(crate) fn for_market_data(config: &AlpacaDataClientConfig) -> anyhow::Result<Self> {
        Self::new(
            &config.market_http_url()?,
            &config.market_credentials()?,
            config.http_timeout_secs,
            config.proxy_url.as_ref().map(SecretString::expose_secret),
        )
    }

    pub(crate) fn for_execution(config: &AlpacaExecutionClientConfig) -> anyhow::Result<Self> {
        Self::new(
            &config.trading_http_url()?,
            &config.credentials()?,
            config.http_timeout_secs,
            config.proxy_url.as_ref().map(SecretString::expose_secret),
        )
    }

    pub(crate) fn for_trading_data(config: &AlpacaDataClientConfig) -> anyhow::Result<Self> {
        Self::new(
            &config.trading_http_url()?,
            &config.credentials()?,
            config.http_timeout_secs,
            config.proxy_url.as_ref().map(SecretString::expose_secret),
        )
    }

    fn new(
        base_url: &Url,
        credentials: &AlpacaCredentials,
        timeout_secs: u64,
        proxy_url: Option<&str>,
    ) -> anyhow::Result<Self> {
        let headers = HashMap::from([
            ("APCA-API-KEY-ID".to_string(), credentials.key().to_owned()),
            (
                "APCA-API-SECRET-KEY".to_string(),
                credentials.secret().to_owned(),
            ),
            ("Content-Type".to_string(), "application/json".to_string()),
        ]);
        let client = HttpClient::builder()
            .redact_url(true)
            .headers(headers)
            .header_keys(vec![RATE_LIMIT_RESET.to_owned()])
            .timeout_secs(timeout_secs)
            .use_system_proxy(base_url.scheme() == "https")
            .maybe_proxy_url(proxy_url.map(str::to_owned))
            .redirect_policy(HttpRedirectPolicy::Reject)
            .build()?;
        Ok(Self {
            client,
            base_url: base_url.as_str().trim_end_matches('/').to_owned(),
            credentials: Arc::new(credentials.clone()),
            market_closes: Arc::default(),
        })
    }

    pub(crate) fn credentials(&self) -> &AlpacaCredentials {
        &self.credentials
    }

    /// Loads the missing range once, including for concurrent lookups of spread legs.
    pub(crate) async fn market_closes(
        &self,
        dates: BTreeSet<Date>,
    ) -> anyhow::Result<BTreeMap<Date, Time>> {
        #[derive(Deserialize)]
        struct TradingDay {
            date: Date,
            close: Time,
        }

        if dates.is_empty() {
            return Ok(BTreeMap::new());
        }

        let mut closes = self.market_closes.lock().await;
        let mut missing = dates
            .iter()
            .copied()
            .filter(|date| !closes.contains_key(date));
        if let Some(start) = missing.next() {
            let end = missing.next_back().unwrap_or(start);
            let days: Vec<TradingDay> = self
                .get("/v2/calendar", &[("start", start), ("end", end)])
                .await
                .with_context(|| {
                    format!("Loading Alpaca trading calendar from {start} to {end}")
                })?;
            closes.extend(days.into_iter().map(|day| (day.date, day.close)));
        }
        Ok(dates
            .into_iter()
            .filter_map(|date| closes.get(&date).map(|&close| (date, close)))
            .collect())
    }

    pub(crate) async fn get<T: DeserializeOwned, Q: Serialize>(
        &self,
        path: &str,
        query: &Q,
    ) -> anyhow::Result<T> {
        let response = self
            .client
            .request_with_params(
                Method::GET,
                self.url(path),
                Some(query),
                None,
                None,
                None,
                None,
            )
            .await?;
        self.decode(response, &Method::GET)
    }

    pub(crate) async fn post<T: DeserializeOwned, B: Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> anyhow::Result<T> {
        self.send(&Method::POST, path, body).await
    }

    pub(crate) async fn patch<T: DeserializeOwned, B: Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> anyhow::Result<T> {
        self.send(&Method::PATCH, path, body).await
    }

    pub(crate) async fn delete(&self, path: &str) -> anyhow::Result<()> {
        let response = self
            .client
            .delete(self.url(path), None, None, None, None)
            .await?;
        self.check_status(response, &Method::DELETE)?;
        Ok(())
    }

    async fn send<T: DeserializeOwned, B: Serialize>(
        &self,
        method: &Method,
        path: &str,
        body: &B,
    ) -> anyhow::Result<T> {
        let body = serde_json::to_vec(body)?;
        let response = self
            .client
            .request(
                method.clone(),
                self.url(path),
                None,
                None,
                Some(body),
                None,
                None,
            )
            .await?;
        self.decode(response, method)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    fn check_status(
        &self,
        response: HttpResponse,
        method: &Method,
    ) -> anyhow::Result<HttpResponse> {
        if response.status.is_success() {
            return Ok(response);
        }
        let details = serde_json::from_slice::<ErrorResponse>(&response.body).ok();
        let status = response.status.as_u16();
        let rate_limit_reset = if status == 429 {
            response
                .headers
                .get(RATE_LIMIT_RESET)
                .and_then(|value| value.parse().ok())
                .and_then(|seconds| Timestamp::from_second(seconds).ok())
        } else {
            None
        };
        let code = details.as_ref().and_then(|error| error.code);
        // Alpaca also uses 403 for order risk checks (e.g. buying power and available quantity).
        let order_refusal = method != Method::GET && code == Some(40_310_000);
        let mut message = match status {
            401 | 407 => with_broker_code("authentication rejected", code),
            403 if !order_refusal => with_broker_code("access forbidden", code),
            _ => details.and_then(|error| error.message).unwrap_or_default(),
        };

        // Prefer the longer value when one credential contains the other.
        let mut values = [self.credentials.key(), self.credentials.secret()];
        values.sort_unstable_by_key(|value| Reverse(value.len()));
        for value in values {
            if message.contains(value) {
                message = message.replace(value, REDACTED);
            }
        }

        Err(AlpacaApiError {
            status,
            code,
            rate_limit_reset,
            message,
        }
        .into())
    }

    fn decode<T: DeserializeOwned>(
        &self,
        response: HttpResponse,
        method: &Method,
    ) -> anyhow::Result<T> {
        let response = self.check_status(response, method)?;
        serde_json::from_slice(&response.body).map_err(|e| {
            // A data error may include the original value in its formatted text.
            anyhow::anyhow!(
                "Invalid Alpaca response (HTTP {}, JSON {:?} error at line {} column {})",
                response.status.as_u16(),
                e.classify(),
                e.line(),
                e.column(),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use rstest::rstest;

    use super::*;

    fn http_client() -> AlpacaHttpClient {
        let config = AlpacaDataClientConfig::builder()
            .api_key("credential-canary".into())
            .api_secret("credential-canary-private-suffix".into())
            .build();
        AlpacaHttpClient::for_trading_data(&config).unwrap()
    }

    #[rstest]
    #[case(429, Some("1795450391"), Some(1_795_450_391))]
    #[case(429, None, None)]
    #[case(429, Some("soon"), None)]
    #[case(429, Some("9223372036854775807"), None)]
    #[case(503, Some("1795450391"), None)]
    fn preserves_rate_limit_reset_on_throttled_responses(
        #[case] status: u16,
        #[case] header: Option<&str>,
        #[case] expected: Option<i64>,
    ) {
        let response = HttpResponse {
            status: status.try_into().unwrap(),
            headers: header
                .map(|value| (RATE_LIMIT_RESET.to_owned(), value.to_owned()))
                .into_iter()
                .collect(),
            body: r#"{"code":42910000,"message":"broker message"}"#.into(),
        };
        let error = http_client()
            .check_status(response, &Method::GET)
            .unwrap_err()
            .downcast::<AlpacaApiError>()
            .unwrap();
        assert_eq!(error.status, status);
        assert_eq!(error.code, Some(42_910_000));
        assert_eq!(error.message, "broker message");
        assert_eq!(error.rate_limit_reset.map(|t| t.as_second()), expected);
    }

    #[rstest]
    #[case(
        401,
        Method::POST,
        Some(40_110_000),
        "credential-canary",
        "authentication rejected (code 40110000)"
    )]
    #[case(
        403,
        Method::GET,
        Some(40_310_000),
        "credential-canary",
        "access forbidden (code 40310000)"
    )]
    #[case(403, Method::POST, None, "credential-canary", "access forbidden")]
    #[case(407, Method::GET, None, "credential-canary", "authentication rejected")]
    #[case(
        403,
        Method::POST,
        Some(40_310_000),
        "insufficient buying power",
        "insufficient buying power"
    )]
    #[case(
        422,
        Method::PATCH,
        Some(42_210_000),
        "invalid limit price",
        "invalid limit price"
    )]
    fn distinguishes_authentication_from_order_errors(
        #[case] status: u16,
        #[case] method: Method,
        #[case] code: Option<u64>,
        #[case] message: &str,
        #[case] expected: &str,
    ) {
        let response = HttpResponse {
            status: status.try_into().unwrap(),
            headers: HashMap::new(),
            body: serde_json::json!({"code":code, "message":message})
                .to_string()
                .into(),
        };
        let err = http_client().check_status(response, &method).unwrap_err();
        assert_eq!(err.to_string(), format!("Alpaca HTTP {status}: {expected}"));
        assert!(!format!("{err:?}").contains("credential-canary"));
    }

    #[rstest]
    #[case::whitespace(
        r#"{"message":"\t invalid\u0000limit\r\n  price \u2003 "}"#,
        "invalid limit price"
    )]
    #[case::blank(r#"{"message":" \t\n "}"#, "Order command rejected")]
    #[case::code_only(r#"{"code":42210000}"#, "Order command rejected (code 42210000)")]
    #[case::unexpected_body("<html>credential-canary</html>", "Order command rejected")]
    fn strategy_reason_uses_only_the_broker_message(#[case] body: &str, #[case] expected: &str) {
        let response = HttpResponse {
            status: 422_u16.try_into().unwrap(),
            headers: HashMap::new(),
            body: body.to_owned().into(),
        };
        let error = http_client()
            .check_status(response, &Method::PATCH)
            .unwrap_err()
            .downcast::<AlpacaApiError>()
            .unwrap();

        assert_eq!(error.strategy_reason(), expected);
        assert!(!error.to_string().contains("credential-canary"));
    }

    #[rstest]
    fn strategy_reason_bounds_characters_without_truncating_the_diagnostic() {
        let message = "\u{e9}".repeat(257);
        let error = AlpacaApiError {
            status: 422,
            code: None,
            rate_limit_reset: None,
            message: message.clone(),
        };

        assert_eq!(error.strategy_reason(), "\u{e9}".repeat(256));
        assert_eq!(error.to_string(), format!("Alpaca HTTP 422: {message}"));
    }

    #[rstest]
    #[case(429, "quota exceeded")]
    #[case(503, "venue unavailable")]
    fn error_message_redacts_credentials_and_keeps_diagnostics(
        #[case] status: u16,
        #[case] reason: &str,
    ) {
        let response = HttpResponse {
            status: status.try_into().unwrap(),
            headers: HashMap::from([(RATE_LIMIT_RESET.to_owned(), "1795450391".to_owned())]),
            body: serde_json::json!({
                "code":42_910_000,
                "message":format!(
                    "{reason} (credential-canary credential-canary-private-suffix credential-canary)",
                ),
            })
            .to_string()
            .into(),
        };
        let error = http_client()
            .check_status(response, &Method::GET)
            .unwrap_err();
        let typed = error.downcast_ref::<AlpacaApiError>().unwrap();
        assert_eq!(typed.status, status);
        assert_eq!(typed.code, Some(42_910_000));
        assert_eq!(
            typed.rate_limit_reset.map(|t| t.as_second()),
            (status == 429).then_some(1_795_450_391),
        );
        assert_eq!(
            typed.message,
            format!("{reason} ({REDACTED} {REDACTED} {REDACTED})"),
        );
        let diagnostic = format!("{error:#} {error:?}");
        assert!(!diagnostic.contains("credential-canary"));
        assert!(!diagnostic.contains("private-suffix"));
    }

    #[rstest]
    fn malformed_success_omits_values_from_error_chain() {
        let response = HttpResponse {
            status: 200.try_into().unwrap(),
            headers: HashMap::new(),
            body: r#""credential-canary-private-suffix""#.into(),
        };
        let client = http_client();
        let value = client
            .decode::<String>(response.clone(), &Method::GET)
            .unwrap();
        assert_eq!(value, "credential-canary-private-suffix");
        let error = client.decode::<u64>(response, &Method::GET).unwrap_err();
        let diagnostic = format!("{error:#} {error:?}");
        assert!(diagnostic.contains("HTTP 200, JSON Data error at line 1 column"));
        assert!(!diagnostic.contains("credential-canary"));
    }

    #[tokio::test]
    async fn http_transport_and_debug_omit_endpoints_and_headers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let config = AlpacaDataClientConfig::builder()
            .api_key("credential-canary-key".into())
            .api_secret("credential-canary-secret".into())
            .base_url_http_trading(format!("http://{address}/endpoint-canary"))
            .build();
        let http = AlpacaHttpClient::for_trading_data(&config).unwrap();
        let result = http
            .get::<serde_json::Value, _>("/probe", &[("token", "query-canary")])
            .await
            .unwrap_err();
        let diagnostic = format!("{http:#?} {result:#} {result:?}");
        for forbidden in [
            "credential-canary",
            "endpoint-canary",
            "query-canary",
            &address.to_string(),
        ] {
            assert!(!diagnostic.contains(forbidden), "{diagnostic}");
        }
    }
}
