//! Per-task rate limits: kombu's `TokenBucket` with `capacity=1`, as Celery's
//! worker builds one per rate-limited task (per worker).
use std::time::Duration;
use tokio::time::Instant;

#[derive(Debug, Clone)]
pub struct TokenBucket {
    /// Tokens per second.
    rate: f64,
    tokens: f64,
    last: Option<Instant>,
}

impl TokenBucket {
    /// Starts full (one token), as kombu's does.
    pub fn new(rate_per_sec: f64) -> Self {
        Self {
            rate: rate_per_sec,
            tokens: 1.0,
            last: None,
        }
    }

    fn refill(&mut self, now: Instant) {
        if let Some(last) = self.last {
            let earned = now.saturating_duration_since(last).as_secs_f64() * self.rate;
            self.tokens = (self.tokens + earned).min(1.0);
        }
        self.last = Some(now);
    }

    /// Takes a token if one is available.
    pub fn can_consume(&mut self, now: Instant) -> bool {
        self.refill(now);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// How long until a token is available.
    pub fn expected_time(&mut self, now: Instant) -> Duration {
        self.refill(now);
        let missing = (1.0 - self.tokens).max(0.0);
        Duration::from_secs_f64(missing / self.rate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn bucket_starts_full_then_refills() {
        let mut b = TokenBucket::new(2.0);
        let now = Instant::now();
        assert!(b.can_consume(now));
        assert!(!b.can_consume(now));
        assert_eq!(b.expected_time(now), Duration::from_millis(500));
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(b.can_consume(Instant::now()));
    }
}
