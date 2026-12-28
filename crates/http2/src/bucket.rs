// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::options::Budget;
use std::time::Instant;

const NANOS: u128 = 1_000_000_000;

/// A token bucket, refilled in whole tokens without losing the time toward
/// the next one.
#[derive(Debug)]
pub(crate) struct Bucket {
    budget: Budget,
    tokens: u32,
    // When `tokens` was last refilled to, so that a partial token carries.
    refilled: Instant,
}

impl Bucket {
    pub(crate) fn new(budget: Budget, now: Instant) -> Self {
        Self {
            budget,
            tokens: budget.capacity,
            refilled: now,
        }
    }

    /// Take a token, or report the budget spent.
    pub(crate) fn take(&mut self, now: Instant) -> bool {
        if self.tokens == 0 {
            self.refill(now);
        }
        match self.tokens.checked_sub(1) {
            Some(tokens) => {
                self.tokens = tokens;
                true
            }
            None => false,
        }
    }

    fn refill(&mut self, now: Instant) {
        let rate = u128::from(self.budget.refill_rate);
        let elapsed = now.saturating_duration_since(self.refilled).as_nanos();
        let tokens = elapsed * rate / NANOS;
        if tokens == 0 {
            return;
        }
        let capacity = u128::from(self.budget.capacity);
        if tokens >= capacity {
            self.tokens = self.budget.capacity;
            self.refilled = now;
        } else {
            // Fewer than `capacity` tokens, so the cast and the time are exact.
            self.tokens = tokens as u32;
            let nanos = tokens * NANOS / rate;
            self.refilled += std::time::Duration::from_nanos(nanos as u64);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn refills_at_its_rate_and_no_further_than_its_capacity() {
        let start = Instant::now();
        let mut bucket = Bucket::new(
            Budget {
                capacity: 2,
                refill_rate: 4,
            },
            start,
        );
        assert!(bucket.take(start));
        assert!(bucket.take(start));
        assert!(!bucket.take(start));
        // A quarter second makes one token, and an eighth more makes none.
        assert!(bucket.take(start + Duration::from_millis(250)));
        assert!(!bucket.take(start + Duration::from_millis(375)));
        // The eighth carries toward the next.
        assert!(bucket.take(start + Duration::from_millis(500)));
        assert!(!bucket.take(start + Duration::from_millis(500)));
        // A long pause refills to the capacity only.
        let later = start + Duration::from_secs(60);
        assert!(bucket.take(later));
        assert!(bucket.take(later));
        assert!(!bucket.take(later));
    }
}
