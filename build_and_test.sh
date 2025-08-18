#!/bin/bash

echo "Building Rust application..."
cargo build --release

echo "Starting Docker services..."
docker-compose up -d

echo "Waiting for services to be ready..."
sleep 10

echo "Testing health endpoint..."
curl http://localhost:9999/health

echo "Testing payment endpoint..."
curl -X POST http://localhost:9999/payments \
  -H "Content-Type: application/json" \
  -d @test_payment.json

echo "Testing summary endpoint..."
curl http://localhost:9999/payments-summary

echo "Stopping services..."
docker-compose down