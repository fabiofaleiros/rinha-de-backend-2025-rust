use anyhow::Result;
use reqwest::{Client, ClientBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tracing::{debug, warn};

use crate::models::payment::ProcessorPaymentRequest;

#[derive(Clone)]
pub struct ProcessorClient {
    client: Client,
    default_url: String,
    fallback_url: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct HealthResponse {
    failing: bool,
    #[serde(rename = "minResponseTime")]
    min_response_time: u32,
}

impl ProcessorClient {
    pub fn new(default_url: String, fallback_url: String) -> Self {
        let client = ClientBuilder::new()
            .pool_max_idle_per_host(20)
            .pool_idle_timeout(Duration::from_secs(60))
            .timeout(Duration::from_millis(2000))
            .connect_timeout(Duration::from_millis(500))
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(30))
            .http1_only()
            .user_agent("rinha-backend/1.0")
            .build()
            .expect("Failed to create HTTP client");

        Self {
            client,
            default_url,
            fallback_url,
        }
    }

    pub async fn process_payment(
        &self,
        processor: &str,
        request: &ProcessorPaymentRequest,
    ) -> Result<()> {
        let url = self.get_payment_url(processor);
        
        debug!("Sending payment to {}: correlation_id={}", processor, request.correlation_id);
        
        let response = self
            .client
            .post(&url)
            .json(request)
            .send()
            .await?;

        match response.status() {
            StatusCode::OK => {
                debug!("Payment processed successfully by {}", processor);
                Ok(())
            }
            StatusCode::CONFLICT => {
                warn!("Duplicate payment rejected by {}", processor);
                Err(anyhow::anyhow!("Duplicate payment"))
            }
            status => {
                warn!("Payment failed on {} with status: {}", processor, status);
                Err(anyhow::anyhow!("Payment processor error: {}", status))
            }
        }
    }

    pub async fn check_health(&self, processor: &str) -> Result<u32> {
        let url = self.get_health_url(processor);
        
        debug!("Checking health for processor: {}", processor);
        
        let response = self
            .client
            .get(&url)
            .timeout(Duration::from_millis(2000))
            .send()
            .await?;

        match response.status() {
            StatusCode::OK => {
                let health: HealthResponse = response.json().await?;
                debug!("Health check successful for {}: failing={}, minResponseTime={}", 
                       processor, health.failing, health.min_response_time);
                
                if health.failing {
                    Err(anyhow::anyhow!("Processor reports failing status"))
                } else {
                    Ok(health.min_response_time)
                }
            }
            StatusCode::TOO_MANY_REQUESTS => {
                warn!("Health check rate limited for {}", processor);
                Err(anyhow::anyhow!("Rate limited"))
            }
            status => {
                warn!("Health check failed for {} with status: {}", processor, status);
                Err(anyhow::anyhow!("Health check error: {}", status))
            }
        }
    }

    fn get_payment_url(&self, processor: &str) -> String {
        match processor {
            "default" => format!("{}/payments", self.default_url),
            "fallback" => format!("{}/payments", self.fallback_url),
            _ => panic!("Unknown processor: {}", processor),
        }
    }

    fn get_health_url(&self, processor: &str) -> String {
        match processor {
            "default" => format!("{}/payments/service-health", self.default_url),
            "fallback" => format!("{}/payments/service-health", self.fallback_url),
            _ => panic!("Unknown processor: {}", processor),
        }
    }
}
