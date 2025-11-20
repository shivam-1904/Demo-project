# Event-Driven Microservices Architecture (Go)

A professional event-driven microservices system built with Go, Kafka, MS SQL Server, and Redis.

## Architecture Overview

This project implements an event-driven microservices architecture with the following components:

- **Producers**: User Service, Order Service, Payment Service (Producer)
- **Event Streaming**: Apache Kafka
- **Consumers**: Inventory Service, Payment Service (Consumer), Notification Service
- **Database**: MS SQL Server
- **API Layer**: REST API for data retrieval
- **Error Handling**: Redis Dead Letter Queue (DLQ)
- **Observability**: Metrics, Logging, and Tracing

## Project Structure

```
.
├── cmd/
│   ├── user-service/          # User Service Producer
│   ├── order-service/          # Order Service Producer
│   ├── payment-producer/       # Payment Service Producer
│   ├── inventory-service/      # Inventory Service Consumer
│   ├── payment-consumer/       # Payment Service Consumer
│   ├── notification-service/   # Notification Service Consumer
│   └── api-service/            # REST API Service
├── internal/
│   ├── kafka/                  # Kafka client utilities
│   ├── database/               # Database connection and models
│   ├── redis/                  # Redis DLQ client
│   ├── observability/          # Metrics, logging, tracing
│   └── config/                 # Configuration management
├── migrations/                 # Database migrations
├── docker-compose.yml          # Docker Compose setup
└── README.md

```

## Prerequisites

- Go 1.21+
- Docker and Docker Compose
- Kafka (via Docker)
- MS SQL Server (via Docker)
- Redis (via Docker)

## Quick Start

1. **Clone and setup:**
   ```bash
   go mod download
   ```

2. **Start infrastructure:**
   ```bash
   docker-compose up -d
   ```

3. **Run migrations:**
   ```bash
   go run cmd/migrate/main.go
   ```

4. **Start services:**
   ```bash
   # Terminal 1 - User Service
   go run cmd/user-service/main.go
   
   # Terminal 2 - Order Service
   go run cmd/order-service/main.go
   
   # Terminal 3 - Payment Producer
   go run cmd/payment-producer/main.go
   
   # Terminal 4 - Inventory Service
   go run cmd/inventory-service/main.go
   
   # Terminal 5 - Payment Consumer
   go run cmd/payment-consumer/main.go
   
   # Terminal 6 - Notification Service
   go run cmd/notification-service/main.go
   
   # Terminal 7 - API Service
   go run cmd/api-service/main.go
   ```

## Services

### Producers
- **User Service**: Publishes user events (registration, profile updates)
- **Order Service**: Publishes order events (created, updated, cancelled)
- **Payment Producer**: Publishes payment events (initiated, completed)

### Consumers
- **Inventory Service**: Consumes order events, updates inventory
- **Payment Consumer**: Consumes payment events, processes payments
- **Notification Service**: Consumes all events, sends notifications

### API Service
- REST API for querying data from the database
- Endpoints:
  - `GET /health` - Health check
  - `GET /metrics` - Prometheus metrics
  - `GET /orders` - List all orders (supports `?limit=N`)
  - `GET /orders/:id` - Get order by ID
  - `GET /payments` - List all payments (supports `?limit=N`)
  - `GET /payments/:id` - Get payment by ID
  - `GET /inventory` - Get inventory status
  - `GET /dlq/:topic` - Get failed events from DLQ (supports `?limit=N`)

## Configuration

Create a `.env` file in the root directory:

```env
# Kafka
KAFKA_BROKERS=localhost:9092

# Database
DB_HOST=localhost
DB_PORT=1433
DB_USER=sa
DB_PASSWORD=YourStrong@Passw0rd
DB_NAME=eventdb

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_PASSWORD=

# Service Ports
USER_SERVICE_PORT=8001
ORDER_SERVICE_PORT=8002
PAYMENT_PRODUCER_PORT=8003
INVENTORY_SERVICE_PORT=8004
PAYMENT_CONSUMER_PORT=8005
NOTIFICATION_SERVICE_PORT=8006
API_SERVICE_PORT=8080
```

## API Endpoints Examples

### Producer Services

**User Service** (Port 8001):
```bash
# Register a user
curl -X POST http://localhost:8001/users/user123/register?email=user@example.com

# Update user
curl -X POST http://localhost:8001/users/user123/update?email=newemail@example.com
```

**Order Service** (Port 8002):
```bash
# Create an order
curl -X POST http://localhost:8002/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user123","product_id":"prod456","quantity":2,"amount":99.99}'

# Update order status
curl -X PUT http://localhost:8002/orders/order123?status=completed
```

**Payment Producer** (Port 8003):
```bash
# Initiate payment
curl -X POST http://localhost:8003/payments \
  -H "Content-Type: application/json" \
  -d '{"order_id":"order123","amount":99.99,"payment_method":"credit_card"}'
```

### API Service

**Query Data** (Port 8080):
```bash
# Get all orders
curl http://localhost:8080/orders

# Get specific order
curl http://localhost:8080/orders/order123

# Get payments
curl http://localhost:8080/payments

# Get inventory
curl http://localhost:8080/inventory

# Get failed events from DLQ
curl http://localhost:8080/dlq/order-events
```

## Observability

### Metrics

All services expose Prometheus metrics at `/metrics`:
- `events_published_total` - Total events published by topic and service
- `events_consumed_total` - Total events consumed by topic and service
- `events_processed_total` - Total events processed successfully
- `events_failed_total` - Total events that failed processing
- `event_processing_duration_seconds` - Processing latency histogram
- `dlq_count` - Number of events in Dead Letter Queue
- `db_query_duration_seconds` - Database query latency (P95, P99)

### Logging

- **Format**: Structured JSON logging
- **Levels**: debug, info, warn, error
- **Fields**: Includes service name, event IDs, timestamps, and context

### Monitoring Dashboard

You can scrape metrics from all services and visualize in Grafana:
- User Service: `http://localhost:8001/metrics`
- Order Service: `http://localhost:8002/metrics`
- Payment Producer: `http://localhost:8003/metrics`
- Inventory Service: `http://localhost:8004/metrics`
- Payment Consumer: `http://localhost:8005/metrics`
- Notification Service: `http://localhost:8006/metrics`
- API Service: `http://localhost:8080/metrics`

## Development

### Using Makefile

```bash
# Start infrastructure
make docker-up

# Run migrations
make migrate

# Build all services
make build

# Run services (separate terminals)
make run-producers
make run-consumers
make run-api
```

### Using Scripts

**Linux/Mac:**
```bash
chmod +x scripts/start-all.sh
./scripts/start-all.sh
```

**Windows:**
```powershell
.\scripts\start-all.ps1
```

## Architecture Diagram

See `architecture-diagram.md` and `architecture-diagram-detailed.md` for visual architecture diagrams.

## License

MIT

