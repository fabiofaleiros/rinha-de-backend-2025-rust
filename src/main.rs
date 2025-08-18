use anyhow::Result;
use axum::{
    routing::{get, post},
    Router,
};
use std::net::SocketAddr;
use tower_http::trace::TraceLayer;
use tracing::{info, Level};

mod config;
mod handlers;
mod services;
mod models;
mod database;
mod utils;

use config::AppConfig;
use database::{postgres::DatabasePool, redis::RedisPool};
use handlers::{payments, summary};
use services::{
    circuit_breaker::CircuitBreakerService,
    health_service::HealthCheckService,
    payment_service::PaymentService,
};
use utils::processor_client::ProcessorClient;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    dotenvy::dotenv().ok();

    let config = AppConfig::from_env()?;
    
    // Initialize database connections
    info!("Connecting to database...");
    let db = DatabasePool::new(&config.database_url).await?;
    
    info!("Connecting to Redis...");
    let redis = RedisPool::new(&config.redis_url).await?;
    
    // Initialize HTTP client for processors
    let processor_client = ProcessorClient::new(
        config.default_processor_url.clone(),
        config.fallback_processor_url.clone(),
    );
    
    // Initialize services
    let circuit_breaker = CircuitBreakerService::new(redis.clone());
    let health_service = HealthCheckService::new(processor_client.clone(), redis.clone());
    let payment_service = PaymentService::new(
        db,
        redis,
        processor_client,
        health_service,
        circuit_breaker,
    );

    // Start background services
    payment_service.start_background_services().await;
    
    let app = Router::new()
        .route("/payments", post(payments::process_payment))
        .route("/payments-summary", get(summary::get_payments_summary))
        .route("/health", get(|| async { "OK" }))
        .with_state(payment_service)
        .layer(TraceLayer::new_for_http());

    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    info!("Starting server on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}