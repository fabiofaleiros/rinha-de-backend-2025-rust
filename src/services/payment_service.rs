use anyhow::Result;
use chrono::Utc;
use std::time::Instant;
use tracing::{debug, error, info, warn};

use crate::database::{postgres::DatabasePool, redis::RedisPool};
use crate::models::{
    health::ProcessorChoice,
    payment::{PaymentRecord, PaymentRequest, ProcessorPaymentRequest},
    summary::{PaymentsSummary, SummaryQuery},
};
use crate::services::{
    circuit_breaker::CircuitBreakerService,
    health_service::HealthCheckService,
};
use crate::utils::processor_client::ProcessorClient;

#[derive(thiserror::Error, Debug)]
pub enum ProcessingError {
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),
    
    #[error("HTTP client error: {0}")]
    HttpClient(#[from] reqwest::Error),
    
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    
    #[error("Both processors are unavailable")]
    AllProcessorsDown,
    
    #[error("Payment already processed")]
    DuplicatePayment,
    
    #[error("Invalid input: {message}")]
    InvalidInput { message: String },

    #[error("Processor error: {0}")]
    ProcessorError(String),

    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),
}

#[derive(Clone)]
pub struct PaymentService {
    db: DatabasePool,
    redis: RedisPool,
    processor_client: ProcessorClient,
    health_service: HealthCheckService,
    circuit_breaker: CircuitBreakerService,
}

impl PaymentService {
    pub fn new(
        db: DatabasePool,
        redis: RedisPool,
        processor_client: ProcessorClient,
        health_service: HealthCheckService,
        circuit_breaker: CircuitBreakerService,
    ) -> Self {
        Self {
            db,
            redis,
            processor_client,
            health_service,
            circuit_breaker,
        }
    }

    pub async fn process_payment(&self, request: PaymentRequest) -> Result<PaymentRecord, ProcessingError> {
        let start_time = Instant::now();
        let requested_at = Utc::now();

        // Fast input validation
        self.validate_payment_request(&request)?;

        // Parallel duplicate check and processor selection
        let (duplicate_check, processor_choice) = tokio::join!(
            self.db.check_duplicate(&request.correlation_id),
            self.select_processor_fast()
        );

        if duplicate_check? {
            return Err(ProcessingError::DuplicatePayment);
        }

        // Fast processor execution with minimal overhead
        let (processor_used, processing_result) = match processor_choice {
            ProcessorChoice::Default => {
                ("default", self.try_processor_fast("default", &request, requested_at).await)
            }
            ProcessorChoice::Fallback => {
                ("fallback", self.try_processor_fast("fallback", &request, requested_at).await)
            }
            ProcessorChoice::DefaultWithFallback => {
                // Optimized fallback with immediate retry
                match self.try_processor_fast("default", &request, requested_at).await {
                    Ok(_) => ("default", Ok(())),
                    Err(_) => {
                        ("fallback", self.try_processor_fast("fallback", &request, requested_at).await)
                    }
                }
            }
            ProcessorChoice::None => {
                return Err(ProcessingError::AllProcessorsDown);
            }
        };

        // Handle result with minimal logging for performance
        match processing_result {
            Ok(_) => {
                // Always record payment in DB - if processor succeeded, we must record it
                match self.db.record_payment(&request, processor_used, requested_at).await {
                    Ok(record) => {
                        let latency = start_time.elapsed();
                        if latency.as_millis() > 50 {
                            debug!("Slow payment: {}ms", latency.as_millis());
                        }
                        Ok(record)
                    }
                    Err(db_err) => {
                        // Critical: processor succeeded but DB failed - retry DB insert with exponential backoff
                        error!(
                            correlation_id = %request.correlation_id,
                            processor = %processor_used,
                            error = %db_err,
                            "Payment succeeded at processor but DB insert failed - retrying"
                        );

                        // Retry DB insert up to 3 times with exponential backoff
                        for retry in 1..=3 {
                            tokio::time::sleep(tokio::time::Duration::from_millis(retry * 10)).await;
                            
                            match self.db.record_payment(&request, processor_used, requested_at).await {
                                Ok(record) => {
                                    debug!(
                                        correlation_id = %request.correlation_id,
                                        retry = retry,
                                        "DB insert succeeded on retry"
                                    );
                                    return Ok(record);
                                }
                                Err(e) => {
                                    warn!(
                                        correlation_id = %request.correlation_id,
                                        retry = retry,
                                        error = %e,
                                        "DB insert retry failed"
                                    );
                                }
                            }
                        }
                        
                        // If all retries failed, this creates inconsistency - return error to trigger failure response
                        error!(
                            correlation_id = %request.correlation_id,
                            "All DB insert retries failed - payment will be inconsistent"
                        );
                        Err(ProcessingError::Database(sqlx::Error::PoolTimedOut))
                    }
                }
            }
            Err(e) => Err(ProcessingError::ProcessorError(e.to_string()))
        }
    }

    // Optimized processor selection with minimal async overhead
    async fn select_processor_fast(&self) -> ProcessorChoice {
        // Aggressive default preference for maximum profit
        let health_choice = self.health_service.select_best_processor().await;
        
        match health_choice {
            ProcessorChoice::Default => {
                // Always try default first - circuit breaker check is lighter
                ProcessorChoice::Default
            }
            ProcessorChoice::Fallback => {
                // Even when health suggests fallback, try default with fallback
                ProcessorChoice::DefaultWithFallback
            }
            ProcessorChoice::DefaultWithFallback => ProcessorChoice::DefaultWithFallback,
            ProcessorChoice::None => ProcessorChoice::DefaultWithFallback, // Last resort
        }
    }

    async fn select_processor(&self) -> ProcessorChoice {
        let processor_choice = self.health_service.select_best_processor().await;
        
        // Check circuit breaker state for refinement
        match processor_choice {
            ProcessorChoice::Default => {
                if self.circuit_breaker.is_closed("default").await {
                    ProcessorChoice::Default
                } else if self.circuit_breaker.should_attempt_reset("default").await {
                    // Transition to half-open and try
                    let _ = self.circuit_breaker.transition_to_half_open("default").await;
                    ProcessorChoice::DefaultWithFallback
                } else {
                    ProcessorChoice::Fallback
                }
            }
            ProcessorChoice::Fallback => {
                if self.circuit_breaker.is_closed("fallback").await {
                    ProcessorChoice::Fallback
                } else {
                    ProcessorChoice::None
                }
            }
            other => other,
        }
    }

    // Fast processor call with minimal circuit breaker overhead
    async fn try_processor_fast(
        &self,
        processor: &str,
        request: &PaymentRequest,
        requested_at: chrono::DateTime<Utc>,
    ) -> Result<()> {
        let processor_request = ProcessorPaymentRequest {
            correlation_id: request.correlation_id,
            amount: request.amount,
            requested_at,
        };

        let result = self.processor_client.process_payment(processor, &processor_request).await;

        // Minimal circuit breaker updates - fire and forget for performance
        match &result {
            Ok(_) => {
                let _ = tokio::spawn({
                    let cb = self.circuit_breaker.clone();
                    let proc = processor.to_string();
                    async move { cb.record_success(&proc).await }
                });
            }
            Err(_) => {
                let _ = tokio::spawn({
                    let cb = self.circuit_breaker.clone();
                    let proc = processor.to_string();
                    async move { cb.record_failure(&proc).await }
                });
            }
        }

        result
    }

    async fn try_processor(
        &self,
        processor: &str,
        request: &PaymentRequest,
        requested_at: chrono::DateTime<Utc>,
    ) -> Result<()> {
        let processor_request = ProcessorPaymentRequest {
            correlation_id: request.correlation_id,
            amount: request.amount,
            requested_at,
        };

        let start_time = Instant::now();
        let result = self.processor_client.process_payment(processor, &processor_request).await;
        let latency = start_time.elapsed();

        match &result {
            Ok(_) => {
                debug!(
                    processor = %processor,
                    latency_ms = %latency.as_millis(),
                    "Processor call successful"
                );
                let _ = self.circuit_breaker.record_success(processor).await;
            }
            Err(e) => {
                warn!(
                    processor = %processor,
                    latency_ms = %latency.as_millis(),
                    error = %e,
                    "Processor call failed"
                );
                
                if latency > std::time::Duration::from_millis(5000) {
                    let _ = self.circuit_breaker.record_timeout(processor).await;
                } else {
                    let _ = self.circuit_breaker.record_failure(processor).await;
                }
            }
        }

        result
    }

    pub async fn get_payments_summary(&self, query: SummaryQuery) -> Result<PaymentsSummary, ProcessingError> {
        // Try cache first
        let cache_key = format!(
            "summary:{}:{}",
            query.from.map(|d| d.timestamp()).unwrap_or(0),
            query.to.map(|d| d.timestamp()).unwrap_or(0)
        );

        if let Ok(Some(cached)) = self.redis.get::<PaymentsSummary>(&cache_key).await {
            debug!("Returning cached summary");
            return Ok(cached);
        }

        // Query database
        let summary_rows = self.db.get_payments_summary(query.from, query.to).await?;
        let summary = PaymentsSummary::from_rows(summary_rows);

        // Cache for 30 seconds
        let _ = self.redis.set_ex(&cache_key, &summary, 30).await;

        debug!(
            default_requests = %summary.default.total_requests,
            default_amount = %summary.default.total_amount,
            fallback_requests = %summary.fallback.total_requests,
            fallback_amount = %summary.fallback.total_amount,
            "Generated payments summary"
        );

        Ok(summary)
    }

    fn validate_payment_request(&self, request: &PaymentRequest) -> Result<(), ProcessingError> {
        if request.amount <= 0.0 {
            return Err(ProcessingError::InvalidInput {
                message: "Amount must be positive".to_string(),
            });
        }

        if request.amount > 1_000_000.0 {
            return Err(ProcessingError::InvalidInput {
                message: "Amount too large".to_string(),
            });
        }

        // UUID validation is handled by serde during deserialization
        Ok(())
    }

    pub async fn start_background_services(&self) {
        // Start health check background service
        self.health_service.start_background_health_checks().await;
        
        info!("Background services started");
    }
}