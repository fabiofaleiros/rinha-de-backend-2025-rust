# Rinha de Backend 2025 - Rust Implementation

A high-performance payment processing gateway implementation in Rust for the Rinha de Backend 2025 challenge.

## Overview

This implementation creates an intelligent payment routing system that intermediates between two Payment Processors (Default with lower fees, Fallback with higher fees) to maximize profit and minimize latency.

## Architecture

### Key Components

- **Load Balancer (Nginx)**: Distributes traffic across multiple API instances on port 9999
- **API Servers (Axum + Tokio)**: Async payment processing with connection pooling  
- **Database Layer**: PostgreSQL for persistence, Redis for caching and circuit breaker state
- **Health Monitor Service**: Manages processor availability with 5-second rate limiting
- **Circuit Breaker Pattern**: Automatic failover and recovery for fault tolerance

### Resource Allocation

- **Total**: 1.5 CPU cores and 350MB RAM across all Docker services
- **Nginx**: 0.1 CPU, 50MB RAM
- **API Instance 1**: 0.4 CPU, 100MB RAM
- **API Instance 2**: 0.4 CPU, 100MB RAM  
- **PostgreSQL**: 0.3 CPU, 100MB RAM
- **Redis**: 0.3 CPU, 50MB RAM

## Implementation Strategy

### Intelligent Payment Routing

1. **Default Processor First**: Always attempt Default before Fallback to minimize fees
2. **Circuit Breaker**: Aggressive settings for Default (3 failures, 5s timeout), conservative for Fallback (5 failures, 10s timeout)
3. **Health Monitoring**: Continuous monitoring with 5-second rate limiting
4. **Automatic Fallback**: Seamless failover when processors are down

### Performance Optimizations

- **Connection Pooling**: Database and HTTP connection reuse
- **Async Processing**: Fully asynchronous with Tokio runtime
- **Memory Management**: Arc/RwLock for thread-safe shared state
- **Caching Strategy**: Redis for health status and summary data
- **Request Deduplication**: Based on correlationId for consistency

## API Endpoints

### POST /payments

Process payment requests with intelligent routing.

**Request Body:**
```json
{
  "correlationId": "550e8400-e29b-41d4-a716-446655440000",
  "amount": 100.50
}
```

**Response:**
- `200 OK`: Payment processed successfully
- `409 Conflict`: Duplicate payment (same correlationId)
- `400 Bad Request`: Invalid input
- `503 Service Unavailable`: All processors down

### GET /payments-summary

Return aggregated payment statistics for auditing.

**Query Parameters:**
- `from` (optional): Start date filter (ISO 8601)
- `to` (optional): End date filter (ISO 8601)

**Response:**
```json
{
  "totalRequests": 1000,
  "totalAmount": 50000.00,
  "processorsBreakdown": {
    "default": {
      "totalRequests": 900,
      "totalAmount": 45000.00
    },
    "fallback": {
      "totalRequests": 100,
      "totalAmount": 5000.00
    }
  }
}
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Rust 1.75+ (for local development)

### Running with Docker

1. **Start all services:**
   ```bash
   docker-compose up
   ```

2. **Test the API:**
   ```bash
   # Test health endpoint
   curl http://localhost:9999/health
   
   # Process a payment
   curl -X POST http://localhost:9999/payments \
     -H "Content-Type: application/json" \
     -d '{"correlationId":"550e8400-e29b-41d4-a716-446655440000","amount":100.50}'
   
   # Get summary
   curl http://localhost:9999/payments-summary
   
   # Get summary with date filters
   curl "http://localhost:9999/payments-summary?from=2025-01-01T00:00:00Z&to=2025-12-31T23:59:59Z"
   ```

3. **Stop services:**
   ```bash
   docker-compose down
   ```
