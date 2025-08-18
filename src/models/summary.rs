use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentsSummary {
    pub default: ProcessorSummary,
    pub fallback: ProcessorSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessorSummary {
    #[serde(rename = "totalRequests")]
    pub total_requests: i64,
    #[serde(rename = "totalAmount")]
    pub total_amount: f64,
}

#[derive(Debug, Clone)]
pub struct SummaryRow {
    pub processor: String,
    pub total_requests: i64,
    pub total_amount: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryQuery {
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
}

impl PaymentsSummary {
    pub fn from_rows(rows: Vec<SummaryRow>) -> Self {
        let mut default_summary = ProcessorSummary {
            total_requests: 0,
            total_amount: 0.0,
        };
        let mut fallback_summary = ProcessorSummary {
            total_requests: 0,
            total_amount: 0.0,
        };

        for row in rows {
            let amount = f64::try_from(row.total_amount).unwrap_or(0.0);
            
            match row.processor.as_str() {
                "default" => {
                    default_summary.total_requests = row.total_requests;
                    default_summary.total_amount = amount;
                },
                "fallback" => {
                    fallback_summary.total_requests = row.total_requests;
                    fallback_summary.total_amount = amount;
                },
                _ => {}
            }
        }

        Self {
            default: default_summary,
            fallback: fallback_summary,
        }
    }
}
