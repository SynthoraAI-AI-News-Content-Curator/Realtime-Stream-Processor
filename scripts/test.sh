#!/bin/bash

# Test script for Stream Processor
set -e

echo "=== Running Tests ==="

# Start test dependencies
echo "Starting test services..."
docker-compose -f docker-compose.test.yml up -d

# Wait for services to be ready
echo "Waiting for services..."
sleep 10

# Run unit tests
echo "Running unit tests..."
go test -v -race -coverprofile=coverage.out ./...

# Run integration tests
echo "Running integration tests..."
go test -v -tags=integration ./...

# Run benchmarks
echo "Running benchmarks..."
go test -bench=. -benchmem ./... | tee bench.txt

# Generate coverage report
echo "Generating coverage report..."
go tool cover -html=coverage.out -o coverage.html
go tool cover -func=coverage.out

# Stop test services
echo "Stopping test services..."
docker-compose -f docker-compose.test.yml down

echo "=== Tests Complete ==="
echo "Coverage report: coverage.html"
echo "Benchmark results: bench.txt"
