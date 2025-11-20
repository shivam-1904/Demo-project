#!/bin/bash

# Start all services
echo "Starting all services..."

# Start producers in background
echo "Starting producer services..."
go run cmd/user-service/main.go &
USER_PID=$!

go run cmd/order-service/main.go &
ORDER_PID=$!

go run cmd/payment-producer/main.go &
PAYMENT_PRODUCER_PID=$!

# Start consumers in background
echo "Starting consumer services..."
go run cmd/inventory-service/main.go &
INVENTORY_PID=$!

go run cmd/payment-consumer/main.go &
PAYMENT_CONSUMER_PID=$!

go run cmd/notification-service/main.go &
NOTIFICATION_PID=$!

# Start API service in foreground
echo "Starting API service..."
go run cmd/api-service/main.go &
API_PID=$!

echo "All services started!"
echo "User Service PID: $USER_PID"
echo "Order Service PID: $ORDER_PID"
echo "Payment Producer PID: $PAYMENT_PRODUCER_PID"
echo "Inventory Service PID: $INVENTORY_PID"
echo "Payment Consumer PID: $PAYMENT_CONSUMER_PID"
echo "Notification Service PID: $NOTIFICATION_PID"
echo "API Service PID: $API_PID"
echo ""
echo "Press Ctrl+C to stop all services"

# Wait for interrupt
trap "kill $USER_PID $ORDER_PID $PAYMENT_PRODUCER_PID $INVENTORY_PID $PAYMENT_CONSUMER_PID $NOTIFICATION_PID $API_PID; exit" INT TERM

wait

