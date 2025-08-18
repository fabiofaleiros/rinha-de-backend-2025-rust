use anyhow::Result;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{PgPool, postgres::PgPoolOptions, Row};
use std::time::Duration;
use uuid::Uuid;

use crate::models::{
    payment::{PaymentRecord, PaymentRequest},
    summary::{SummaryRow},
};

#[derive(Clone)]
pub struct DatabasePool {
    pool: PgPool,
}

impl DatabasePool {
    pub async fn new(database_url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .min_connections(5)
            .max_connections(20)
            .acquire_timeout(Duration::from_secs(30))
            .idle_timeout(Duration::from_secs(10))
            .max_lifetime(Duration::from_secs(300))
            .connect(database_url)
            .await?;

        // Warm up the pool
        for _ in 0..5 {
            let _conn = pool.acquire().await?;
        }

        Ok(Self { pool })
    }

    pub async fn check_duplicate(&self, correlation_id: &Uuid) -> Result<bool> {
        let row = sqlx::query("SELECT correlation_id FROM payments WHERE correlation_id = $1")
            .bind(correlation_id)
            .fetch_optional(&self.pool)
            .await?;

        Ok(row.is_some())
    }

    pub async fn record_payment(
        &self,
        request: &PaymentRequest,
        processor: &str,
        requested_at: DateTime<Utc>,
    ) -> Result<PaymentRecord> {
        let mut tx = self.pool.begin().await?;

        // Check for duplicate within transaction
        let existing = sqlx::query("SELECT correlation_id FROM payments WHERE correlation_id = $1 FOR UPDATE")
            .bind(&request.correlation_id)
            .fetch_optional(&mut *tx)
            .await?;

        if existing.is_some() {
            tx.rollback().await?;
            return Err(anyhow::anyhow!("Duplicate payment"));
        }

        let processed_at = Utc::now();
        
        sqlx::query(
            r#"
            INSERT INTO payments (correlation_id, amount, processor, requested_at, processed_at)
            VALUES ($1, $2, $3, $4, $5)
            "#
        )
        .bind(&request.correlation_id)
        .bind(Decimal::from_f64_retain(request.amount).unwrap_or(Decimal::ZERO))
        .bind(processor)
        .bind(requested_at)
        .bind(processed_at)
        .execute(&mut *tx)
        .await?;

        let payment_record = PaymentRecord {
            id: 0, // We don't need the actual ID for our use case
            correlation_id: request.correlation_id,
            amount: request.amount,
            processor: processor.to_string(),
            requested_at,
            processed_at,
            created_at: processed_at,
        };

        tx.commit().await?;
        Ok(payment_record)
    }

    pub async fn get_payments_summary(
        &self,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
    ) -> Result<Vec<SummaryRow>> {
        let mut query = sqlx::query(
            r#"
            SELECT 
                processor,
                COUNT(*) as total_requests,
                COALESCE(SUM(amount), 0)::DECIMAL as total_amount
            FROM payments 
            WHERE ($1::timestamptz IS NULL OR requested_at >= $1)
              AND ($2::timestamptz IS NULL OR requested_at <= $2)
            GROUP BY processor
            "#
        );
        
        query = query.bind(from).bind(to);
        
        let rows = query.fetch_all(&self.pool).await?;

        let summary_rows = rows
            .into_iter()
            .map(|row| SummaryRow {
                processor: row.get("processor"),
                total_requests: row.get::<i64, _>("total_requests"),
                total_amount: row.get::<rust_decimal::Decimal, _>("total_amount"),
            })
            .collect();

        Ok(summary_rows)
    }
}
