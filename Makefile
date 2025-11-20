.PHONY: help build run-producers run-consumers run-api migrate docker-up docker-down clean

help:
	@echo "Available commands:"
	@echo "  make docker-up       - Start Docker containers (Kafka, MS SQL, Redis)"
	@echo "  make docker-down     - Stop Docker containers"
	@echo "  make migrate         - Run database migrations"
	@echo "  make build           - Build all services"
	@echo "  make run-producers   - Run all producer services"
	@echo "  make run-consumers   - Run all consumer services"
	@echo "  make run-api         - Run API service"
	@echo "  make clean           - Clean build artifacts"

docker-up:
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 10

docker-down:
	docker-compose down

migrate:
	go run cmd/migrate/main.go

build:
	@echo "Building services..."
	@go build -o bin/user-service ./cmd/user-service
	@go build -o bin/order-service ./cmd/order-service
	@go build -o bin/payment-producer ./cmd/payment-producer
	@go build -o bin/inventory-service ./cmd/inventory-service
	@go build -o bin/payment-consumer ./cmd/payment-consumer
	@go build -o bin/notification-service ./cmd/notification-service
	@go build -o bin/api-service ./cmd/api-service
	@echo "Build complete!"

run-producers:
	@echo "Starting producer services..."
	@go run cmd/user-service/main.go &
	@go run cmd/order-service/main.go &
	@go run cmd/payment-producer/main.go &
	@echo "Producer services started. Press Ctrl+C to stop."

run-consumers:
	@echo "Starting consumer services..."
	@go run cmd/inventory-service/main.go &
	@go run cmd/payment-consumer/main.go &
	@go run cmd/notification-service/main.go &
	@echo "Consumer services started. Press Ctrl+C to stop."

run-api:
	@echo "Starting API service..."
	@go run cmd/api-service/main.go

clean:
	rm -rf bin/
	go clean

