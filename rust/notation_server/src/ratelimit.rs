//! In-memory token buckets. Keys (addresses, usernames) live only in memory and are never logged.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

struct BucketState {
    buckets: HashMap<String, (f64, Instant)>,
    last_prune: Instant,
}

pub struct RateLimiter {
    capacity: f64,
    refill_per_sec: f64,
    state: Mutex<BucketState>,
}

const PRUNE_ABOVE: usize = 10_000;
const MAX_BUCKETS: usize = 50_000;
const PRUNE_INTERVAL: Duration = Duration::from_secs(5);
const MAX_KEY_LEN: usize = 128;

fn normalize_key(key: &str) -> std::borrow::Cow<'_, str> {
    if key.len() <= MAX_KEY_LEN {
        std::borrow::Cow::Borrowed(key)
    } else {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(key.as_bytes());
        std::borrow::Cow::Owned(format!("sha256:{}", crate::ids::hex(&digest)))
    }
}

impl RateLimiter {
    /// `per_minute` attempts are allowed in a burst; the bucket refills at that rate per minute.
    pub fn per_minute(per_minute: u32) -> Self {
        let n = f64::from(per_minute.max(1));
        Self {
            capacity: n,
            refill_per_sec: n / 60.0,
            state: Mutex::new(BucketState {
                buckets: HashMap::new(),
                last_prune: Instant::now(),
            }),
        }
    }

    /// Takes one token for `key`; on refusal the seconds to wait.
    pub fn check(&self, key: &str) -> Result<(), u64> {
        self.check_at(key, Instant::now())
    }

    pub fn check_at(&self, key: &str, now: Instant) -> Result<(), u64> {
        let norm = normalize_key(key);
        let k = norm.as_ref();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let should_prune = state.buckets.len() > PRUNE_ABOVE
            && now.saturating_duration_since(state.last_prune) >= PRUNE_INTERVAL;
        if should_prune {
            let cap = self.capacity;
            let rate = self.refill_per_sec;
            state.buckets.retain(|_, (tokens, at)| {
                let back = now.saturating_duration_since(*at).as_secs_f64() * rate;
                *tokens + back < cap
            });
            state.last_prune = now;
        }
        let exists = state.buckets.contains_key(k);
        if !exists && state.buckets.len() >= MAX_BUCKETS {
            // One last attempt to reclaim expired entries before failing closed.
            let cap = self.capacity;
            let rate = self.refill_per_sec;
            state.buckets.retain(|_, (tokens, at)| {
                let back = now.saturating_duration_since(*at).as_secs_f64() * rate;
                *tokens + back < cap
            });
            state.last_prune = now;
            if state.buckets.len() >= MAX_BUCKETS {
                return Err(1);
            }
        }
        if !exists {
            state.buckets.insert(k.to_owned(), (self.capacity, now));
        }
        let Some(entry) = state.buckets.get_mut(k) else {
            return Err(1);
        };
        let elapsed = now.saturating_duration_since(entry.1);
        entry.0 = (entry.0 + elapsed.as_secs_f64() * self.refill_per_sec).min(self.capacity);
        entry.1 = now;
        if entry.0 >= 1.0 {
            entry.0 -= 1.0;
            Ok(())
        } else {
            let wait = (1.0 - entry.0) / self.refill_per_sec;
            Err(Duration::from_secs_f64(wait).as_secs().max(1))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_burst_then_refuses() {
        let l = RateLimiter::per_minute(3);
        let t = Instant::now();
        assert!(l.check_at("a", t).is_ok());
        assert!(l.check_at("a", t).is_ok());
        assert!(l.check_at("a", t).is_ok());
        let wait = l.check_at("a", t).unwrap_err();
        assert!((1..=21).contains(&wait), "{wait}");
    }

    #[test]
    fn keys_are_independent() {
        let l = RateLimiter::per_minute(1);
        let t = Instant::now();
        assert!(l.check_at("a", t).is_ok());
        assert!(l.check_at("a", t).is_err());
        assert!(l.check_at("b", t).is_ok());
    }

    #[test]
    fn refills_over_time() {
        let l = RateLimiter::per_minute(60);
        let t = Instant::now();
        for _ in 0..60 {
            assert!(l.check_at("a", t).is_ok());
        }
        assert!(l.check_at("a", t).is_err());
        assert!(l.check_at("a", t + Duration::from_secs(2)).is_ok());
    }

    #[test]
    fn never_exceeds_capacity() {
        let l = RateLimiter::per_minute(2);
        let t = Instant::now();
        assert!(l.check_at("a", t).is_ok());
        let later = t + Duration::from_secs(3600);
        assert!(l.check_at("a", later).is_ok());
        assert!(l.check_at("a", later).is_ok());
        assert!(l.check_at("a", later).is_err());
    }

    #[test]
    fn long_keys_are_normalized_and_rate_limited() {
        let l = RateLimiter::per_minute(1);
        let t = Instant::now();
        let prefix = "x".repeat(MAX_KEY_LEN + 10);
        let k1 = format!("{prefix}-a");
        let k2 = format!("{prefix}-b");
        assert!(l.check_at(&k1, t).is_ok());
        assert!(l.check_at(&k1, t).is_err());
        assert!(l.check_at(&k2, t).is_ok());
        assert!(l.check_at(&k2, t).is_err());
        let state = l.state.lock().unwrap();
        assert_eq!(state.buckets.len(), 2);
        assert!(state.buckets.keys().all(|k| k.starts_with("sha256:")));
    }

    #[test]
    fn max_buckets_fails_closed() {
        let l = RateLimiter::per_minute(1);
        let t = Instant::now();
        for i in 0..MAX_BUCKETS {
            assert!(l.check_at(&format!("k{i}"), t).is_ok());
        }
        assert_eq!(l.check_at("overflow", t), Err(1));
        let state = l.state.lock().unwrap();
        assert_eq!(state.buckets.len(), MAX_BUCKETS);
    }
}
