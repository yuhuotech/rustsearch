use crate::{Result, RsError};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BreakerStats {
    pub used_bytes: usize,
    pub limit_bytes: usize,
    pub tripped_count: usize,
}

/// Deterministic memory circuit breaker preventing OOM during heavy aggregations or queries.
#[derive(Debug)]
pub struct CircuitBreaker {
    limit_bytes: usize,
    used_bytes: AtomicUsize,
    tripped_count: AtomicUsize,
}

impl CircuitBreaker {
    pub fn new(limit_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            limit_bytes: limit_bytes.max(16 * 1024 * 1024),
            used_bytes: AtomicUsize::new(0),
            tripped_count: AtomicUsize::new(0),
        })
    }

    /// Reserves `bytes` from the memory budget; fails fast with HTTP 429 `circuit_breaking_exception` if exceeded.
    pub fn reserve(self: &Arc<Self>, bytes: usize, context: &str) -> Result<MemoryReservation> {
        if bytes == 0 {
            return Ok(MemoryReservation {
                breaker: self.clone(),
                bytes: 0,
            });
        }
        let mut current = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                self.tripped_count.fetch_add(1, Ordering::Relaxed);
                return Err(RsError::CircuitBreaking(format!(
                    "[{context}] data too large, requesting [+{bytes}] bytes overflows circuit breaker limit [{}] bytes",
                    self.limit_bytes
                )));
            };
            if next > self.limit_bytes {
                self.tripped_count.fetch_add(1, Ordering::Relaxed);
                return Err(RsError::CircuitBreaking(format!(
                    "[{context}] data too large, requesting [{next}] bytes which exceeds circuit breaker limit [{}] bytes",
                    self.limit_bytes
                )));
            }
            match self.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Ok(MemoryReservation {
                        breaker: self.clone(),
                        bytes,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub fn stats(&self) -> BreakerStats {
        BreakerStats {
            used_bytes: self.used_bytes.load(Ordering::Relaxed),
            limit_bytes: self.limit_bytes,
            tripped_count: self.tripped_count.load(Ordering::Relaxed),
        }
    }
}

/// RAII guard that automatically releases reserved bytes when dropped.
#[derive(Debug)]
pub struct MemoryReservation {
    breaker: Arc<CircuitBreaker>,
    bytes: usize,
}

impl MemoryReservation {
    pub fn grow(&mut self, additional: usize, context: &str) -> Result<()> {
        let mut extra = self.breaker.reserve(additional, context)?;
        self.bytes += extra.bytes;
        extra.bytes = 0;
        drop(extra);
        Ok(())
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.breaker
                .used_bytes
                .fetch_sub(self.bytes, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_circuit_breaker_reserve_and_release() {
        let cb = CircuitBreaker::new(16 * 1024 * 1024);
        {
            let _g1 = cb.reserve(10 * 1024 * 1024, "agg").unwrap();
            let err = cb.reserve(8 * 1024 * 1024, "agg").unwrap_err();
            assert_eq!(err.status_code(), 429);
            assert_eq!(err.es_error_type(), "circuit_breaking_exception");
        }
        // Automatically released on drop
        assert_eq!(cb.stats().used_bytes, 0);
        assert!(cb.reserve(12 * 1024 * 1024, "agg").is_ok());
    }

    #[test]
    fn test_memory_reservation_grow_does_not_leak_arc() {
        let cb = CircuitBreaker::new(32 * 1024 * 1024);
        assert_eq!(Arc::strong_count(&cb), 1);
        {
            let mut g = cb.reserve(1024, "test").unwrap();
            assert_eq!(Arc::strong_count(&cb), 2);
            for _ in 0..10 {
                g.grow(1024, "test").unwrap();
            }
            assert_eq!(Arc::strong_count(&cb), 2, "grow leaked Arc strong count");
            assert_eq!(cb.stats().used_bytes, 11 * 1024);
        }
        assert_eq!(Arc::strong_count(&cb), 1);
        assert_eq!(cb.stats().used_bytes, 0);
    }
}

#[cfg(test)]
#[path = "breaker_tests.rs"]
mod breaker_tests;
