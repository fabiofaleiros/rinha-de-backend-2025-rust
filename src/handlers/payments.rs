use axum::{extract::State, http::StatusCode, response::Json};
use serde_json::{json, Value};
use tracing::{error, warn};

use crate::models::payment::{PaymentRequest, PaymentResponse};
use crate::services::payment_service::{PaymentService, ProcessingError};

pub async fn process_payment(
    State(payment_service): State<PaymentService>,
    Json(request): Json<PaymentRequest>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    match payment_service.process_payment(request.clone()).await {
        Ok(record) => {
            let response = PaymentResponse {
                success: true,
                correlation_id: record.correlation_id,
            };
            
            Ok((StatusCode::OK, Json(json!(response))))
        }
        Err(ProcessingError::DuplicatePayment) => {
            warn!(correlation_id = %request.correlation_id, "Duplicate payment request");
            Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "Payment already processed",
                    "correlationId": request.correlation_id
                })),
            ))
        }
        Err(ProcessingError::InvalidInput { message }) => {
            warn!(correlation_id = %request.correlation_id, message = %message, "Invalid input");
            Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": message,
                    "correlationId": request.correlation_id
                })),
            ))
        }
        Err(ProcessingError::AllProcessorsDown) => {
            error!(correlation_id = %request.correlation_id, "All processors unavailable");
            Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "error": "Service temporarily unavailable",
                    "correlationId": request.correlation_id
                })),
            ))
        }
        Err(e) => {
            error!(
                correlation_id = %request.correlation_id,
                error = %e,
                "Payment processing failed"
            );
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": "Internal server error",
                    "correlationId": request.correlation_id
                })),
            ))
        }
    }
}