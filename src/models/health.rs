use serde::{Deserialize, Serialize};
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthStatus {
    pub failing: bool,
    #[serde(rename = "minResponseTime")]
    pub min_response_time: u32,
    #[serde(skip, default = "Instant::now")]
    pub last_checked: Instant,
    #[serde(skip)]
    pub consecutive_failures: u32,
}

impl Default for HealthStatus {
    fn default() -> Self {
        Self {
            failing: false,
            min_response_time: 0,
            last_checked: Instant::now(),
            consecutive_failures: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProcessorHealth {
    pub default: HealthStatus,
    pub fallback: HealthStatus,
}

impl Default for ProcessorHealth {
    fn default() -> Self {
        Self {
            default: HealthStatus::default(),
            fallback: HealthStatus::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ProcessorChoice {
    Default,
    Fallback,
    DefaultWithFallback,
    None,
}