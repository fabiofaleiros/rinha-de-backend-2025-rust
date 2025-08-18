use anyhow::Result;
use arc_swap::ArcSwap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{debug, warn};

use crate::database::redis::RedisPool;
use crate::models::health::{HealthStatus, ProcessorHealth, ProcessorChoice};
use crate::utils::processor_client::ProcessorClient;

#[derive(Clone)]
pub struct HealthCheckService {
    processor_client: ProcessorClient,
    redis: RedisPool,
    health_state: Arc<ArcSwap<ProcessorHealth>>,
    last_default_check: Arc<RwLock<Instant>>,
    last_fallback_check: Arc<RwLock<Instant>>,
}

impl HealthCheckService {
    pub fn new(processor_client: ProcessorClient, redis: RedisPool) -> Self {
        Self {
            processor_client,
            redis,
            health_state: Arc::new(ArcSwap::from_pointee(ProcessorHealth::default())),
            last_default_check: Arc::new(RwLock::new(Instant::now() - Duration::from_secs(10))),
            last_fallback_check: Arc::new(RwLock::new(Instant::now() - Duration::from_secs(10))),
        }
    }

    pub async fn get_processor_health(&self) -> ProcessorHealth {
        let current_health = self.health_state.load();
        (**current_health).clone()
    }

    pub async fn select_best_processor(&self) -> ProcessorChoice {
        let health = self.get_processor_health().await;
        
        debug!(
            "Processor health - Default: failing={}, Fallback: failing={}",
            health.default.failing, health.fallback.failing
        );

        // Priority 1: Default processor if healthy
        if !health.default.failing {
            return ProcessorChoice::Default;
        }

        // Priority 2: Fallback as backup
        if !health.fallback.failing {
            return ProcessorChoice::Fallback;
        }

        // Priority 3: Try default anyway (might be recovering)
        ProcessorChoice::DefaultWithFallback
    }

    pub async fn check_health_if_needed(&self, processor: &str) -> Result<()> {
        let should_check = match processor {
            "default" => self.should_check_default().await,
            "fallback" => self.should_check_fallback().await,
            _ => false,
        };

        if should_check {
            self.check_processor_health(processor).await?;
        }

        Ok(())
    }

    async fn should_check_default(&self) -> bool {
        let last_check = *self.last_default_check.read().await;
        last_check.elapsed() >= Duration::from_secs(5)
    }

    async fn should_check_fallback(&self) -> bool {
        let last_check = *self.last_fallback_check.read().await;
        last_check.elapsed() >= Duration::from_secs(5)
    }

    async fn check_processor_health(&self, processor: &str) -> Result<()> {
        // Rate limiting check with Redis
        let rate_limit_key = format!("health_check:{}:last", processor);
        let can_check = self.redis.set_nx(&rate_limit_key, "1", Duration::from_secs(5)).await?;
        
        if !can_check {
            debug!("Rate limited health check for processor: {}", processor);
            return Ok(());
        }

        let start_time = Instant::now();
        let health_result = self.processor_client.check_health(processor).await;
        let response_time = start_time.elapsed();

        let mut new_health = self.health_state.load().as_ref().clone();
        
        match processor {
            "default" => {
                *self.last_default_check.write().await = Instant::now();
                self.update_health_status(&mut new_health.default, health_result, response_time);
            }
            "fallback" => {
                *self.last_fallback_check.write().await = Instant::now();
                self.update_health_status(&mut new_health.fallback, health_result, response_time);
            }
            _ => {}
        }

        self.health_state.store(Arc::new(new_health));

        // Cache the health status in Redis
        let cache_key = format!("health:{}", processor);
        let health_status = match processor {
            "default" => &self.health_state.load().default,
            "fallback" => &self.health_state.load().fallback,
            _ => return Ok(()),
        };
        
        let _ = self.redis.set_ex(&cache_key, health_status, 30).await;

        Ok(())
    }

    fn update_health_status(
        &self,
        status: &mut HealthStatus,
        health_result: Result<u32>,
        response_time: Duration,
    ) {
        status.last_checked = Instant::now();

        match health_result {
            Ok(min_response_time) => {
                status.failing = false;
                status.min_response_time = min_response_time;
                status.consecutive_failures = 0;
                debug!("Processor health check successful, response time: {}ms", response_time.as_millis());
            }
            Err(e) => {
                status.failing = true;
                status.consecutive_failures += 1;
                warn!("Processor health check failed: {}, consecutive failures: {}", e, status.consecutive_failures);
            }
        }
    }

    pub async fn start_background_health_checks(&self) {
        let service = self.clone();
        
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            
            loop {
                interval.tick().await;
                
                if let Err(e) = service.check_health_if_needed("default").await {
                    warn!("Failed to check default processor health: {}", e);
                }
                
                if let Err(e) = service.check_health_if_needed("fallback").await {
                    warn!("Failed to check fallback processor health: {}", e);
                }
            }
        });
    }
}