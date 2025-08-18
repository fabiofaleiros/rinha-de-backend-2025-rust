use axum::{extract::{Query, State}, http::StatusCode, response::Json};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::error;

use crate::models::summary::SummaryQuery;
use crate::services::payment_service::{PaymentService, ProcessingError};

#[derive(Debug, Deserialize)]
pub struct SummaryParams {
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
}

pub async fn get_payments_summary(
    State(payment_service): State<PaymentService>,
    Query(params): Query<SummaryParams>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let query = SummaryQuery {
        from: params.from,
        to: params.to,
    };

    match payment_service.get_payments_summary(query).await {
        Ok(summary) => Ok(Json(json!(summary))),
        Err(ProcessingError::Database(e)) => {
            error!(error = %e, "Database error while generating summary");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": "Database error"
                })),
            ))
        }
        Err(e) => {
            error!(error = %e, "Error generating payments summary");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": "Internal server error"
                })),
            ))
        }
    }
}