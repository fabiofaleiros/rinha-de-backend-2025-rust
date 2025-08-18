#!/bin/bash

# Simple load test script
echo "Starting load test..."

# Function to generate UUID (simple version using random)
generate_uuid() {
  # Generate a simple UUID-like string using random numbers
  printf '%08x-%04x-%04x-%04x-%012x\n' \
    $((RANDOM * RANDOM)) \
    $((RANDOM)) \
    $((4000 + RANDOM % 1000)) \
    $((8000 + RANDOM % 4000)) \
    $((RANDOM * RANDOM * RANDOM))
}

# Test payment endpoint
for i in {1..100}; do
  CORRELATION_ID=$(generate_uuid)
  AMOUNT=$((RANDOM % 1000 + 1))
  
  curl -X POST http://localhost:9999/payments \
    -H "Content-Type: application/json" \
    -d "{\"correlationId\":\"$CORRELATION_ID\",\"amount\":$AMOUNT}" \
    --silent --output /dev/null &
done

wait

echo "Testing summary endpoint..."
curl -X GET "http://localhost:9999/payments-summary"

echo ""
echo "Load test complete!"