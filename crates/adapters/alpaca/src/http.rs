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

mod rate_limit;

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use jiff::{
    Timestamp,
    civil::{Date, Time},
};
use nautilus_core::string::secret::{REDACTED, SecretString};
use nautilus_network::http::{
    HttpClient, HttpClientError, HttpRedirectPolicy, HttpResponse, Method,
};
pub(crate) use rate_limit::RateLimited;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_util::sync::CancellationToken;
use url::Url;

use self::rate_limit::Quotas;
use crate::{
    common::{credential::AlpacaCredentials, enums::AlpacaEnvironment, with_broker_code},
    config::{AlpacaDataClientConfig, AlpacaExecutionClientConfig},
    option_provider::{OptionCatalogEntry, load_option_catalog},
};

pub(crate) const DATA_CLIENT_STOPPED: &str = "Alpaca data client stopped";
const CALENDAR_PATH: &str = "/v2/calendar";
const RATE_LIMIT: &str = "x-ratelimit-limit";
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

pub(crate) fn is_http_error(error: &anyhow::Error) -> bool {
    error.is::<RateLimited>() || error.is::<AlpacaApiError>() || error.is::<HttpClientError>()
}

/// A 429 without a future reset still permits retrying a read after ordinary backoff.
pub(crate) fn broker_rate_limit_delay(error: &anyhow::Error, now: Timestamp) -> Option<Duration> {
    let broker = error
        .downcast_ref::<AlpacaApiError>()
        .filter(|e| e.status == 429)?;
    let delay = broker
        .rate_limit_reset
        .and_then(|reset| Duration::try_from(reset.duration_since(now)).ok())
        .unwrap_or_default();
    Some(delay)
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
    quotas: Arc<Quotas>,
    timeout: Duration,
    market_closes: Arc<tokio::sync::Mutex<BTreeMap<Date, Time>>>,
    pages: Option<Arc<PageRequest>>,
}

#[derive(Debug)]
pub(crate) struct PageRequest {
    cancel: CancellationToken,
    received: AtomicBool,
}

impl PageRequest {
    pub(crate) fn received(&self) -> bool {
        self.received.load(Ordering::Relaxed)
    }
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
            None,
            &config.market_credentials()?,
            config.http_timeout_secs,
            config.proxy_url.as_ref().map(SecretString::expose_secret),
        )
    }

    pub(crate) fn for_execution(config: &AlpacaExecutionClientConfig) -> anyhow::Result<Self> {
        Self::new(
            &config.trading_http_url()?,
            Some(config.environment),
            &config.credentials()?,
            config.http_timeout_secs,
            config.proxy_url.as_ref().map(SecretString::expose_secret),
        )
    }

    pub(crate) fn for_trading_data(config: &AlpacaDataClientConfig) -> anyhow::Result<Self> {
        Self::new(
            &config.trading_http_url()?,
            Some(config.environment),
            &config.credentials()?,
            config.http_timeout_secs,
            config.proxy_url.as_ref().map(SecretString::expose_secret),
        )
    }

    fn new(
        base_url: &Url,
        trading: Option<AlpacaEnvironment>,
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
            .header_keys(vec![RATE_LIMIT.to_owned(), RATE_LIMIT_RESET.to_owned()])
            .timeout_secs(timeout_secs)
            .use_system_proxy(base_url.scheme() == "https")
            .maybe_proxy_url(proxy_url.map(str::to_owned))
            .redirect_policy(HttpRedirectPolicy::Reject)
            .build()?;
        Ok(Self {
            client,
            base_url: base_url.as_str().trim_end_matches('/').to_owned(),
            credentials: Arc::new(credentials.clone()),
            quotas: Quotas::shared(base_url, trading, credentials.key()),
            timeout: Duration::from_secs(timeout_secs),
            market_closes: Arc::default(),
            pages: None,
        })
    }

    pub(crate) fn for_request(&self, cancel: CancellationToken) -> (Self, Arc<PageRequest>) {
        let pages = Arc::new(PageRequest {
            cancel,
            received: AtomicBool::new(false),
        });
        let http = Self {
            pages: Some(pages.clone()),
            ..self.clone()
        };
        (http, pages)
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.pages.as_ref().is_some_and(|p| p.cancel.is_cancelled())
    }

    // A completed read lets the collector finish with its rows or original error.
    pub(crate) async fn get_page<T: DeserializeOwned, Q: Serialize>(
        &self,
        path: &str,
        query: &Q,
    ) -> Option<anyhow::Result<T>> {
        let result = self.read(path, query).await?;
        if let Some(pages) = &self.pages {
            pages.received.store(true, Ordering::Relaxed);
        }
        Some(result)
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
            // On cancellation, keep the closes already verified in the cache.
            if let Some(days) = self
                .read::<Vec<TradingDay>, _>(CALENDAR_PATH, &[("start", start), ("end", end)])
                .await
                .transpose()
                .with_context(|| format!("Loading Alpaca trading calendar from {start} to {end}"))?
            {
                closes.extend(days.into_iter().map(|day| (day.date, day.close)));
            }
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
        self.read(path, query).await.context(DATA_CLIENT_STOPPED)?
    }

    async fn read<T: DeserializeOwned, Q: Serialize>(
        &self,
        path: &str,
        query: &Q,
    ) -> Option<anyhow::Result<T>> {
        let read = self.request(&Method::GET, path, Some(query), None);
        let response = match &self.pages {
            Some(pages) => tokio::select! {
                biased;
                () = pages.cancel.cancelled() => return None,
                result = read => result,
            },
            None => read.await,
        };
        Some(response.and_then(|r| self.decode(r, &Method::GET)))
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
            .request::<()>(&Method::DELETE, path, None, None)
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
        let response = self.request::<()>(method, path, None, Some(body)).await?;
        self.decode(response, method)
    }

    async fn request<Q: Serialize>(
        &self,
        method: &Method,
        path: &str,
        query: Option<&Q>,
        body: Option<Vec<u8>>,
    ) -> anyhow::Result<HttpResponse> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let quota = self.quotas.for_path(path);
        quota.admit(method, deadline).await?;
        let url = format!("{}{path}", self.base_url);
        let send =
            self.client
                .request_with_params(method.clone(), url, query, None, body, None, None);
        let response = tokio::time::timeout_at(deadline, send)
            .await
            .map_err(|_| HttpClientError::TimeoutError("Alpaca HTTP request timed out".into()))??;

        if let Some(limit) = response
            .headers
            .get(RATE_LIMIT)
            .and_then(|value| value.parse().ok())
        {
            quota.set_limit(limit);
        }
        Ok(response)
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
pub(crate) mod tests {
    use std::collections::HashMap;

    use axum::{Json, Router, http::StatusCode};
    use rstest::rstest;
    use tokio::net::TcpListener;

    use super::*;

    pub(crate) async fn spend_trading_quota(http: &AlpacaHttpClient, limit: u32, calls: u32) {
        let quota = http.quotas.for_path("/v2/account");
        quota.set_limit(limit.try_into().unwrap());
        let deadline = tokio::time::Instant::now() + http.timeout;
        for _ in 0..calls {
            quota.admit(&Method::GET, deadline).await.unwrap();
        }
    }

    fn http_client() -> AlpacaHttpClient {
        let config = AlpacaDataClientConfig::builder()
            .api_key("credential-canary".into())
            .api_secret("credential-canary-private-suffix".into())
            .build();
        AlpacaHttpClient::for_trading_data(&config).unwrap()
    }

    #[tokio::test]
    async fn cancelled_calendar_waiter_keeps_cached_close() {
        let cancel = CancellationToken::new();
        let (http, _) = http_client().for_request(cancel.clone());
        let date: Date = "2026-11-27".parse().unwrap();
        let close: Time = "13:00".parse().unwrap();

        // Another lookup holds the calendar lock while fetching a different date.
        let mut calendar = http.market_closes.lock().await;
        calendar.insert(date, close);
        let lookup = http.market_closes(BTreeSet::from([date]));
        tokio::pin!(lookup);
        assert!(futures_util::poll!(&mut lookup).is_pending());
        cancel.cancel();
        assert!(futures_util::poll!(&mut lookup).is_pending());

        drop(calendar);
        assert_eq!(lookup.await.unwrap(), BTreeMap::from([(date, close)]));
    }

    #[tokio::test]
    async fn trading_clients_share_quota_across_methods_and_recreation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().fallback(async move |method: Method, uri: axum::http::Uri| {
            tx.send(method).unwrap();
            let limit = if uri.path() == CALENDAR_PATH {
                "1000"
            } else {
                "4"
            };
            ([("X-RateLimit-Limit", limit)], Json(7))
        });

        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let data = AlpacaDataClientConfig::builder()
            .base_url_http_trading(format!("{url}/"))
            .base_url_http(url.clone())
            .api_key("shared-key".into())
            .api_secret("secret".into())
            .build();
        let execution = AlpacaExecutionClientConfig::builder()
            .base_url_http(url)
            .api_key("shared-key".into())
            .api_secret("secret".into())
            .build();
        let trading = AlpacaHttpClient::for_trading_data(&data).unwrap();
        assert_eq!(trading.get::<u32, _>("/assets", &()).await.unwrap(), 7);
        drop(trading);
        let execution = AlpacaHttpClient::for_execution(&execution).unwrap();
        assert_eq!(execution.post::<u32, _>("/orders", &()).await.unwrap(), 7);
        assert_eq!(
            execution.patch::<u32, _>("/orders/1", &()).await.unwrap(),
            7
        );
        execution.delete("/orders/1").await.unwrap();
        let blocked = execution.delete("/orders/2").await.unwrap_err();
        assert!(blocked.is::<RateLimited>());
        drop(execution);
        let recreated = AlpacaHttpClient::for_trading_data(&data).unwrap();
        assert_eq!(
            recreated.get::<u32, _>(CALENDAR_PATH, &()).await.unwrap(),
            7
        );
        let blocked = recreated.get::<u32, _>("/assets", &()).await.unwrap_err();
        assert!(blocked.is::<RateLimited>());
        let market = AlpacaHttpClient::for_market_data(&data).unwrap();
        assert_eq!(market.get::<u32, _>("/bars", &()).await.unwrap(), 7);
        let sent: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
        assert_eq!(
            sent,
            [
                Method::GET,
                Method::POST,
                Method::PATCH,
                Method::DELETE,
                Method::GET,
                Method::GET
            ]
        );
        server.abort();
    }

    #[rstest]
    #[case::standard("200")]
    #[case::zero_limit("0")]
    #[case::invalid_limit("invalid")]
    #[tokio::test]
    async fn broker_balance_and_reset_do_not_override_local_usage(#[case] limit: &'static str) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = AlpacaExecutionClientConfig::builder()
            .base_url_http(format!("http://{}", listener.local_addr().unwrap()))
            .api_key("recovery-key".into())
            .api_secret("secret".into())
            .build();
        let reset = Timestamp::now().as_second() + 60;
        let app = Router::new().fallback(async move |method: Method| {
            let status = if method == Method::POST {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::OK
            };
            (
                status,
                [
                    ("X-RateLimit-Limit", limit.to_owned()),
                    ("X-RateLimit-Remaining", "0".to_owned()),
                    ("X-RateLimit-Reset", reset.to_string()),
                ],
                Json(42),
            )
        });

        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let client = AlpacaHttpClient::for_execution(&config).unwrap();
        assert_eq!(client.get::<u32, _>("/account", &()).await.unwrap(), 42);
        let error = client.post::<u32, _>("/orders", &()).await.unwrap_err();
        let remote = error.downcast_ref::<AlpacaApiError>().unwrap();
        assert_eq!(remote.status, 429);
        assert_eq!(remote.rate_limit_reset.unwrap().as_second(), reset);
        assert_eq!(client.get::<u32, _>("/account", &()).await.unwrap(), 42);
        server.abort();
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
