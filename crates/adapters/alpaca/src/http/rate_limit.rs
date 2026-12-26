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

//! Process-local REST budgets shared by Alpaca clients and standalone queries.

use std::{
    collections::HashMap,
    num::NonZeroU32,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use nautilus_network::http::Method;
use url::{Origin, Url};

use crate::common::{enums::AlpacaEnvironment, urls};

const MINUTE: Duration = Duration::from_mins(1);
const DEFAULT_LIMIT: u32 = 200;

// Each nanosecond restores `limit` units, preserving fractional credit
const TOKEN: u128 = MINUTE.as_nanos();

static QUOTAS: LazyLock<Mutex<HashMap<Scope, Arc<Quotas>>>> = LazyLock::new(Mutex::default);

#[derive(PartialEq, Eq, Hash)]
struct Scope {
    service: &'static str,
    origin: Origin,
    key: blake3::Hash,
}

/// Local refusal before transmission. A broker HTTP 429 is separate evidence.
#[derive(Debug, thiserror::Error)]
#[error("Alpaca REST rate limit reached, request not sent (retry in {delay:.2?})", delay = self.retry_after())]
pub(crate) struct RateLimited {
    pub(crate) retry_at: tokio::time::Instant,
}

impl RateLimited {
    pub(crate) fn retry_after(&self) -> Duration {
        self.retry_at
            .saturating_duration_since(tokio::time::Instant::now())
    }
}

#[derive(Default)]
pub(super) struct Quotas {
    api: Quota,
    calendar: Quota,
}

impl Quotas {
    pub(super) fn shared(url: &Url, trading: Option<AlpacaEnvironment>, key: &str) -> Arc<Self> {
        let scope = Scope {
            service: trading.map_or(urls::MARKET_HTTP_URL, urls::trading_http_url),
            origin: url.origin(),
            key: blake3::hash(key.as_bytes()),
        };
        let mut quotas = QUOTAS.lock().expect("Alpaca quota registry");
        let now = tokio::time::Instant::now();

        // Standalone lookups can drop their last client between consecutive calls
        quotas.retain(|_, quotas| {
            Arc::strong_count(quotas) > 1 || quotas.api.active(now) || quotas.calendar.active(now)
        });
        quotas.entry(scope).or_default().clone()
    }

    pub(super) fn for_path(&self, path: &str) -> &Quota {
        // The calendar has its own balance even on the Trading API host
        if path == super::CALENDAR_PATH {
            &self.calendar
        } else {
            &self.api
        }
    }
}

#[derive(Default)]
pub(super) struct Quota {
    bucket: Mutex<Bucket>,
    readers: tokio::sync::Mutex<()>,
}

impl Quota {
    fn active(&self, now: tokio::time::Instant) -> bool {
        let bucket = self.bucket.lock().expect("Alpaca quota");
        bucket.used > 0 && now - bucket.updated_at < MINUTE
    }

    pub(super) fn set_limit(&self, limit: NonZeroU32) {
        let mut bucket = self.bucket.lock().expect("Alpaca quota");
        if bucket.limit != limit.get() {
            // Credit elapsed time at the old rate and keep all local charges
            bucket.refill(tokio::time::Instant::now());
            bucket.limit = limit.get();
        }
    }

    pub(super) async fn admit(
        &self,
        method: &Method,
        deadline: tokio::time::Instant,
    ) -> Result<(), RateLimited> {
        // Queue reads in FIFO order only until admission, before the HTTP request starts
        let is_read = *method == Method::GET;
        let _turn = if is_read {
            Some(
                tokio::time::timeout_at(deadline, self.readers.lock())
                    .await
                    .map_err(|_| RateLimited { retry_at: deadline })?,
            )
        } else {
            None
        };

        loop {
            let retry_at = {
                let mut bucket = self.bucket.lock().expect("Alpaca quota");
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(RateLimited { retry_at: now });
                }

                match bucket.try_admit(now) {
                    Ok(()) => return Ok(()),
                    Err(retry_at) => retry_at,
                }
            };

            if !is_read || retry_at >= deadline {
                return Err(RateLimited { retry_at });
            }
            tokio::time::sleep_until(retry_at).await;
        }
    }
}

struct Bucket {
    limit: u32,
    updated_at: tokio::time::Instant,
    used: u128,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            limit: DEFAULT_LIMIT,
            updated_at: tokio::time::Instant::now(),
            used: 0,
        }
    }
}

impl Bucket {
    fn refill(&mut self, now: tokio::time::Instant) {
        let credit = (now - self.updated_at).as_nanos() * u128::from(self.limit);
        self.used = self.used.saturating_sub(credit);
        self.updated_at = now;
    }

    fn try_admit(&mut self, now: tokio::time::Instant) -> Result<(), tokio::time::Instant> {
        self.refill(now);
        let capacity = u128::from(self.limit) * TOKEN;
        let missing = (self.used + TOKEN).saturating_sub(capacity);
        if missing > 0 {
            let wait = Duration::from_nanos_u128(missing.div_ceil(u128::from(self.limit)));
            return Err(now + wait);
        }

        self.used += TOKEN;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use futures_util::poll;
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn scope_matches_credentials_service_and_normalized_origin() {
        let url = Url::parse("https://APCA.example:443/trading").unwrap();
        let same = Url::parse("https://apca.example/other").unwrap();
        let other = Url::parse("https://apca.example:8443/trading").unwrap();
        let paper = Some(AlpacaEnvironment::Paper);
        let shared = Quotas::shared(&url, paper, "key");
        assert!(Arc::ptr_eq(&shared, &Quotas::shared(&same, paper, "key")));
        for distinct in [
            Quotas::shared(&url, Some(AlpacaEnvironment::Live), "key"),
            Quotas::shared(&url, None, "key"),
            Quotas::shared(&url, paper, "other-key"),
            Quotas::shared(&other, paper, "key"),
        ] {
            assert!(!Arc::ptr_eq(&shared, &distinct));
        }
    }

    #[rstest]
    #[case::standard(200)]
    #[case::elite(1_000)]
    #[case::plus_data(10_000)]
    fn refills_one_request_at_a_time(#[case] limit: u32) {
        let mut bucket = Bucket {
            limit,
            ..Default::default()
        };
        let start = bucket.updated_at;
        for _ in 0..limit {
            bucket.try_admit(start).unwrap();
        }
        let interval = MINUTE / limit;
        let boundary = start + interval;
        assert_eq!(
            bucket.try_admit(boundary - Duration::from_nanos(1)),
            Err(boundary)
        );
        assert_eq!(bucket.try_admit(boundary), Ok(()));
        assert_eq!(bucket.try_admit(boundary), Err(boundary + interval));
    }

    #[tokio::test(start_paused = true)]
    async fn trading_capacity_replenishes_while_requests_are_in_flight() {
        let quota = Quota::default();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);

        for _ in 0..200 {
            quota.admit(&Method::GET, deadline).await.unwrap();
            tokio::time::advance(Duration::from_millis(20)).await;
        }

        // Four seconds of traffic have already restored thirteen calls
        for _ in 0..13 {
            quota.admit(&Method::POST, deadline).await.unwrap();
        }
        let denied = quota.admit(&Method::POST, deadline).await.unwrap_err();
        assert_eq!(denied.retry_after(), Duration::from_millis(200));
        quota.admit(&Method::GET, deadline).await.unwrap();
        assert_eq!(tokio::time::Instant::now(), denied.retry_at);
    }

    async fn exhausted_quota(deadline: tokio::time::Instant) -> Quota {
        let quota = Quota::default();
        for _ in 0..DEFAULT_LIMIT {
            quota.admit(&Method::GET, deadline).await.unwrap();
        }
        quota
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_reads_take_capacity_in_arrival_order() {
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_secs(10);
        let quota = exhausted_quota(deadline).await;
        let first = quota.admit(&Method::GET, deadline);
        let second = quota.admit(&Method::GET, deadline);
        tokio::pin!(first, second);
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());

        // Give the later reader the first poll after a token refills
        let interval = MINUTE / DEFAULT_LIMIT;
        tokio::time::sleep(interval).await;
        assert!(poll!(&mut second).is_pending());
        first.await.unwrap();
        assert_eq!(start.elapsed(), interval);
        second.await.unwrap();
        assert_eq!(start.elapsed(), 2 * interval);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_read_expires_without_spending_capacity() {
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_secs(10);
        let quota = exhausted_quota(deadline).await;
        let first = quota.admit(&Method::GET, deadline);
        tokio::pin!(first);
        assert!(poll!(&mut first).is_pending());

        let short = start + Duration::from_millis(100);
        let queued = quota.admit(&Method::GET, short);
        tokio::pin!(queued);
        assert!(poll!(&mut queued).is_pending());
        tokio::time::sleep_until(short).await;
        assert!(matches!(poll!(&mut queued), std::task::Poll::Ready(Err(_))));

        first.await.unwrap();
        assert_eq!(start.elapsed(), MINUTE / DEFAULT_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn admissions_recheck_after_wait_and_do_not_charge_on_cancellation() {
        let quota = Quota::default();
        let now = tokio::time::Instant::now();
        let deadline = now + MINUTE + Duration::from_secs(5);
        quota.admit(&Method::GET, deadline).await.unwrap();
        quota.set_limit(NonZeroU32::MIN);
        let denied = quota.admit(&Method::POST, deadline).await.unwrap_err();
        assert_eq!(denied.retry_after(), MINUTE);
        let late = quota.admit(&Method::GET, now + MINUTE).await.unwrap_err();
        assert_eq!(late.retry_after(), MINUTE);
        assert_eq!(tokio::time::Instant::now(), now);
        {
            let canceled = quota.admit(&Method::GET, deadline);
            tokio::pin!(canceled);
            assert!(poll!(&mut canceled).is_pending());
        }
        let read = quota.admit(&Method::GET, deadline);
        tokio::pin!(read);
        assert!(poll!(&mut read).is_pending());
        tokio::time::advance(MINUTE).await;
        quota.admit(&Method::POST, deadline).await.unwrap();
        assert_eq!(read.await.unwrap_err().retry_after(), MINUTE);
        tokio::time::advance(MINUTE).await;
        quota.admit(&Method::GET, deadline + MINUTE).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn decreased_limit_preserves_staggered_charges() {
        let quota = Quota::default();
        let now = tokio::time::Instant::now();
        let deadline = now + 2 * MINUTE;
        for _ in 0..3 {
            quota.admit(&Method::GET, deadline).await.unwrap();
            tokio::time::advance(Duration::from_millis(100)).await;
        }

        // One token refilled at the original rate and the next takes thirty seconds
        quota.set_limit(NonZeroU32::new(2).unwrap());
        quota.admit(&Method::GET, deadline).await.unwrap();
        assert_eq!(
            tokio::time::Instant::now() - now,
            Duration::from_millis(30_300)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn interleaved_responses_cannot_restore_the_last_call() {
        let quota = Quota::default();
        let limit = NonZeroU32::new(200).unwrap();
        let now = tokio::time::Instant::now();
        let refill = now + Duration::from_millis(300);
        for _ in 0..197 {
            quota.admit(&Method::POST, refill).await.unwrap();
        }

        // Two reads overlap. Spend the last call between their responses.
        quota.admit(&Method::GET, refill).await.unwrap();
        quota.admit(&Method::GET, refill).await.unwrap();
        quota.set_limit(limit);
        quota.admit(&Method::POST, refill).await.unwrap();
        quota.set_limit(limit);

        let denied = quota.admit(&Method::POST, refill).await.unwrap_err();
        assert_eq!(denied.retry_at, refill);
        assert_eq!(tokio::time::Instant::now(), now);
        tokio::time::sleep_until(refill).await;
        quota.admit(&Method::POST, refill + MINUTE).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn higher_limit_keeps_charges_for_in_flight_requests() {
        let quota = Quota::default();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(60);
        for _ in 0..3 {
            quota.admit(&Method::GET, deadline).await.unwrap();
        }
        quota.set_limit(NonZeroU32::new(1_000).unwrap());
        for _ in 3..1_000 {
            quota.admit(&Method::GET, deadline).await.unwrap();
        }
        let denied = quota.admit(&Method::GET, deadline).await.unwrap_err();
        assert_eq!(denied.retry_at, deadline);
        assert!(quota.admit(&Method::POST, deadline).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_clients_cannot_both_spend_the_last_call() {
        let quota = Arc::new(Quota::default());
        let deadline = tokio::time::Instant::now() + MINUTE;
        quota.admit(&Method::GET, deadline).await.unwrap();
        quota.set_limit(NonZeroU32::new(2).unwrap());
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let consume = || {
            let quota = Arc::clone(&quota);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                quota.admit(&Method::POST, deadline).await.is_ok()
            })
        };
        let (a, b) = tokio::join!(consume(), consume());
        assert_ne!(a.unwrap(), b.unwrap());
    }
}
