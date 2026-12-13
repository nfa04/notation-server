//! In-memory token buckets. Keys (addresses, usernames) live only in memory and are never logged.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct RateLimiter {
    capacity: f64,
    refill_per_sec: f64,
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
}

const PRUNE_ABOVE: usize = 10_000;

impl RateLimiter {
    /// `per_minute` attempts are allowed in a burst; the bucket refills at that rate per minute.
    pub fn per_minute(per_minute: u32) -> Self {
        let n = f64::from(per_minute.max(1));
        Self {
            capacity: n,
            refill_per_sec: n / 60.0,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Takes one token for `key`; on refusal the seconds to wait.
    pub fn check(&self, key: &str) -> Result<(), u64> {
        self.check_at(key, Instant::now())
    }

    pub fn check_at(&self, key: &str, now: Instant) -> Result<(), u64> {
        let mut map = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() > PRUNE_ABOVE {
            let cap = self.capacity;
            let rate = self.refill_per_sec;
            map.retain(|_, (tokens, at)| {
                let back = now.saturating_duration_since(*at).as_secs_f64() * rate;
                *tokens + back < cap
            });
        }
        let entry = map.entry(key.to_owned()).or_insert((self.capacity, now));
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
}
