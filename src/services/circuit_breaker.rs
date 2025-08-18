use anyhow::Result;
use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};

use crate::database::redis::RedisPool;
use crate::models::circuit_breaker::{CircuitBreaker, CircuitState};

#[derive(Clone)]
pub struct CircuitBreakerService {
    breakers: Arc<ArcSwap<HashMap<String, Arc<CircuitBreaker>>>>,
    redis: RedisPool,
}

impl CircuitBreakerService {
    pub fn new(redis: RedisPool) -> Self {
        let mut breakers = HashMap::new();
        
        breakers.insert(
            "default".to_string(),
            Arc::new(CircuitBreaker::new(CircuitBreaker::default_processor_config())),
        );
        
        breakers.insert(
            "fallback".to_string(),
            Arc::new(CircuitBreaker::new(CircuitBreaker::fallback_processor_config())),
        );

        Self {
            breakers: Arc::new(ArcSwap::from_pointee(breakers)),
            redis,
        }
    }

    pub async fn is_closed(&self, processor: &str) -> bool {
        let breakers = self.breakers.load();
        
        if let Some(breaker) = breakers.get(processor) {
            self.evaluate_circuit_state(breaker).await
        } else {
            true // Default to allowing requests if breaker not found
        }
    }

    pub async fn should_attempt_reset(&self, processor: &str) -> bool {
        let breakers = self.breakers.load();
        
        if let Some(breaker) = breakers.get(processor) {
            match &breaker.state {
                CircuitState::Open { opened_at } => {
                    opened_at.elapsed() >= breaker.config.timeout
                }
                CircuitState::HalfOpen { calls_made } => {
                    calls_made.load(Ordering::Relaxed) < breaker.config.half_open_max_calls
                }
                CircuitState::Closed => true,
            }
        } else {
            false
        }
    }

    pub async fn record_success(&self, processor: &str) -> Result<()> {
        let breakers = self.breakers.load();
        
        if let Some(breaker) = breakers.get(processor) {
            breaker.success_count.fetch_add(1, Ordering::Relaxed);
            
            let should_persist = match &breaker.state {
                CircuitState::HalfOpen { calls_made } => {
                    let current_calls = calls_made.fetch_add(1, Ordering::Relaxed);
                    
                    if current_calls >= breaker.config.half_open_max_calls {
                        self.transition_to_closed(processor, breaker).await?;
                        info!("Circuit breaker for {} transitioned to CLOSED after successful recovery", processor);
                        true
                    } else {
                        false
                    }
                }
                _ => {
                    // Reset failure count on success
                    breaker.failure_count.store(0, Ordering::Relaxed);
                    false // Don't persist every success for performance
                }
            };
            
            if should_persist {
                self.persist_circuit_state(processor, breaker).await?;
            }
        }

        Ok(())
    }

    pub async fn record_failure(&self, processor: &str) -> Result<()> {
        let breakers = self.breakers.load();
        
        if let Some(breaker) = breakers.get(processor) {
            let failure_count = breaker.failure_count.fetch_add(1, Ordering::Relaxed) + 1;
            
            let current_timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
                
            breaker.last_failure_time.store(current_timestamp, Ordering::Relaxed);

            if failure_count >= breaker.config.failure_threshold {
                match &breaker.state {
                    CircuitState::Closed | CircuitState::HalfOpen { .. } => {
                        self.transition_to_open(processor, breaker).await?;
                        warn!("Circuit breaker for {} opened after {} failures", processor, failure_count);
                    }
                    _ => {}
                }
            }
            
            self.persist_circuit_state(processor, breaker).await?;
        }

        Ok(())
    }

    pub async fn record_timeout(&self, processor: &str) -> Result<()> {
        // Treat timeouts as failures but with different logging
        warn!("Timeout recorded for processor: {}", processor);
        self.record_failure(processor).await
    }

    async fn evaluate_circuit_state(&self, breaker: &CircuitBreaker) -> bool {
        match &breaker.state {
            CircuitState::Closed => true,
            CircuitState::Open { opened_at } => {
                if opened_at.elapsed() >= breaker.config.timeout {
                    // Time to try half-open
                    debug!("Circuit breaker timeout elapsed, allowing trial requests");
                    false // Will transition to half-open on next request
                } else {
                    false
                }
            }
            CircuitState::HalfOpen { calls_made } => {
                calls_made.load(Ordering::Relaxed) < breaker.config.half_open_max_calls
            }
        }
    }

    async fn transition_to_closed(&self, processor: &str, breaker: &CircuitBreaker) -> Result<()> {
        let mut new_breakers = (**self.breakers.load()).clone();
        
        if let Some(breaker_ref) = new_breakers.get_mut(processor) {
            let new_breaker = Arc::new(CircuitBreaker {
                state: CircuitState::Closed,
                failure_count: AtomicU32::new(0),
                success_count: AtomicU32::new(breaker.success_count.load(Ordering::Relaxed)),
                config: breaker.config.clone(),
                last_failure_time: AtomicU64::new(0),
            });
            
            *breaker_ref = new_breaker;
        }
        
        self.breakers.store(Arc::new(new_breakers));
        Ok(())
    }

    async fn transition_to_open(&self, processor: &str, breaker: &CircuitBreaker) -> Result<()> {
        let mut new_breakers = (**self.breakers.load()).clone();
        
        if let Some(breaker_ref) = new_breakers.get_mut(processor) {
            let new_breaker = Arc::new(CircuitBreaker {
                state: CircuitState::Open { opened_at: Instant::now() },
                failure_count: AtomicU32::new(breaker.failure_count.load(Ordering::Relaxed)),
                success_count: AtomicU32::new(breaker.success_count.load(Ordering::Relaxed)),
                config: breaker.config.clone(),
                last_failure_time: AtomicU64::new(breaker.last_failure_time.load(Ordering::Relaxed)),
            });
            
            *breaker_ref = new_breaker;
        }
        
        self.breakers.store(Arc::new(new_breakers));
        Ok(())
    }

    pub async fn transition_to_half_open(&self, processor: &str) -> Result<()> {
        let mut new_breakers = (**self.breakers.load()).clone();
        
        if let Some(breaker_ref) = new_breakers.get_mut(processor) {
            let breaker = breaker_ref.as_ref();
            let new_breaker = Arc::new(CircuitBreaker {
                state: CircuitState::HalfOpen { calls_made: AtomicU32::new(0) },
                failure_count: AtomicU32::new(breaker.failure_count.load(Ordering::Relaxed)),
                success_count: AtomicU32::new(breaker.success_count.load(Ordering::Relaxed)),
                config: breaker.config.clone(),
                last_failure_time: AtomicU64::new(breaker.last_failure_time.load(Ordering::Relaxed)),
            });
            
            *breaker_ref = new_breaker;
            info!("Circuit breaker for {} transitioned to HALF-OPEN", processor);
        }
        
        self.breakers.store(Arc::new(new_breakers));
        self.persist_circuit_state_by_name(processor).await?;
        
        Ok(())
    }

    async fn persist_circuit_state(&self, processor: &str, breaker: &CircuitBreaker) -> Result<()> {
        let cache_key = format!("circuit:{}", processor);
        
        let state_info = serde_json::json!({
            "failure_count": breaker.failure_count.load(Ordering::Relaxed),
            "success_count": breaker.success_count.load(Ordering::Relaxed),
            "last_failure_time": breaker.last_failure_time.load(Ordering::Relaxed),
            "state": match &breaker.state {
                CircuitState::Closed => "closed",
                CircuitState::Open { .. } => "open",
                CircuitState::HalfOpen { .. } => "half_open",
            }
        });
        
        self.redis.set_ex(&cache_key, &state_info, 300).await?;
        Ok(())
    }

    async fn persist_circuit_state_by_name(&self, processor: &str) -> Result<()> {
        let breakers = self.breakers.load();
        if let Some(breaker) = breakers.get(processor) {
            self.persist_circuit_state(processor, breaker).await?;
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub async fn get_circuit_status(&self, processor: &str) -> Option<String> {
        let breakers = self.breakers.load();
        breakers.get(processor).map(|breaker| {
            match &breaker.state {
                CircuitState::Closed => "closed".to_string(),
                CircuitState::Open { .. } => "open".to_string(),
                CircuitState::HalfOpen { .. } => "half_open".to_string(),
            }
        })
    }
}