use std::sync::atomic::{AtomicU32, AtomicU64};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub enum CircuitState {
    Closed,
    Open { opened_at: Instant },
    HalfOpen { calls_made: AtomicU32 },
}

impl Default for CircuitState {
    fn default() -> Self {
        CircuitState::Closed
    }
}

#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u32,
    pub timeout: Duration,
    pub half_open_max_calls: u32,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 3,
            timeout: Duration::from_secs(5),
            half_open_max_calls: 1,
        }
    }
}

#[derive(Debug)]
pub struct CircuitBreaker {
    pub state: CircuitState,
    pub failure_count: AtomicU32,
    pub success_count: AtomicU32,
    pub config: CircuitBreakerConfig,
    pub last_failure_time: AtomicU64,
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        Self {
            state: CircuitState::Closed,
            failure_count: AtomicU32::new(0),
            success_count: AtomicU32::new(0),
            config,
            last_failure_time: AtomicU64::new(0),
        }
    }

    pub fn default_processor_config() -> CircuitBreakerConfig {
        CircuitBreakerConfig {
            failure_threshold: 3,
            timeout: Duration::from_secs(5),
            half_open_max_calls: 1,
        }
    }

    pub fn fallback_processor_config() -> CircuitBreakerConfig {
        CircuitBreakerConfig {
            failure_threshold: 5,
            timeout: Duration::from_secs(10),
            half_open_max_calls: 3,
        }
    }
}