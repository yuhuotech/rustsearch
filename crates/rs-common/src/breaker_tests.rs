use super::*;
use std::sync::Barrier;

#[test]
fn test_circuit_breaker_zero_reservation_and_min_limit_clamp() {
    let cb = CircuitBreaker::new(1024);
    assert_eq!(cb.stats().limit_bytes, 16 * 1024 * 1024);
    assert_eq!(cb.stats().used_bytes, 0);
    assert_eq!(cb.stats().tripped_count, 0);

    {
        let zero = cb.reserve(0, "zero-op").unwrap();
        assert_eq!(cb.stats().used_bytes, 0);
        drop(zero);
    }
    assert_eq!(cb.stats().used_bytes, 0);
    assert_eq!(cb.stats().tripped_count, 0);
}

#[test]
fn test_circuit_breaker_checked_add_overflow_trips() {
    let cb = CircuitBreaker::new(16 * 1024 * 1024);
    let _guard = cb.reserve(4096, "initial").unwrap();

    let err = cb.reserve(usize::MAX, "overflow-agg").unwrap_err();
    assert_eq!(err.status_code(), 429);
    assert_eq!(err.es_error_type(), "circuit_breaking_exception");
    assert!(
        err.to_string().contains("overflows circuit breaker limit"),
        "unexpected error message: {err}"
    );

    let st = cb.stats();
    assert_eq!(st.used_bytes, 4096);
    assert_eq!(st.tripped_count, 1);
}

#[test]
fn test_memory_reservation_grow_failure_preserves_usage() {
    let cb = CircuitBreaker::new(16 * 1024 * 1024);
    let mut guard = cb.reserve(10 * 1024 * 1024, "agg").unwrap();
    let err = guard.grow(10 * 1024 * 1024, "agg-grow").unwrap_err();
    assert_eq!(err.status_code(), 429);
    assert_eq!(cb.stats().used_bytes, 10 * 1024 * 1024);
    assert_eq!(cb.stats().tripped_count, 1);

    // Zero grow is a no-op
    guard.grow(0, "noop").unwrap();
    assert_eq!(cb.stats().used_bytes, 10 * 1024 * 1024);

    drop(guard);
    assert_eq!(cb.stats().used_bytes, 0);
}

#[test]
fn test_circuit_breaker_concurrent_cas_contention() {
    let cb = CircuitBreaker::new(64 * 1024 * 1024);
    let threads = 8;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);

    for t in 0..threads {
        let cb = cb.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for i in 0..500 {
                let size = ((t + i) % 16 + 1) * 1024;
                let guard = cb.reserve(size, "concurrent").unwrap();
                std::hint::black_box(&guard);
                drop(guard);
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let stats = cb.stats();
    assert_eq!(stats.used_bytes, 0);
    assert_eq!(stats.tripped_count, 0);
}
