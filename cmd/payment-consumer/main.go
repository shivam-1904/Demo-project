package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/event-driven-microservices/internal/config"
	"github.com/event-driven-microservices/internal/database"
	"github.com/event-driven-microservices/internal/kafka"
	"github.com/event-driven-microservices/internal/observability"
	"github.com/event-driven-microservices/internal/redis"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
)

type PaymentEvent struct {
	EventID       string    `json:"event_id"`
	EventType     string    `json:"event_type"`
	PaymentID     string    `json:"payment_id"`
	OrderID       string    `json:"order_id"`
	Amount        float64   `json:"amount"`
	Status        string    `json:"status"`
	PaymentMethod string    `json:"payment_method"`
	Timestamp     time.Time `json:"timestamp"`
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}

	logger := observability.NewLogger(cfg.Log.Level)
	logger.Info("starting payment consumer service")

	// Initialize database
	db, err := database.New(cfg.DB.ConnectionString(), logger)
	if err != nil {
		logger.WithError(err).Fatal("failed to connect to database")
	}
	defer db.Close()

	// Initialize Redis DLQ
	dlq, err := redis.New(cfg.Redis.Host, cfg.Redis.Port, cfg.Redis.Password, logger)
	if err != nil {
		logger.WithError(err).Fatal("failed to connect to Redis")
	}
	defer dlq.Close()

	metrics := observability.NewMetrics()

	// Initialize Kafka consumer
	handler := func(ctx context.Context, eventBytes []byte) error {
		start := time.Now()
		metrics.RecordEventConsumed("payment-events", "payment-consumer")

		var event PaymentEvent
		if err := json.Unmarshal(eventBytes, &event); err != nil {
			metrics.RecordEventFailed("payment-events", "payment-consumer", "unmarshal_error")
			// Store invalid JSON in DLQ
			var rawEvent map[string]interface{}
			json.Unmarshal(eventBytes, &rawEvent) // Try to parse as generic map
			if dlqErr := dlq.StoreFailedEvent(ctx, "payment-events", rawEvent, fmt.Sprintf("failed to unmarshal event: %v", err)); dlqErr != nil {
				logger.WithError(dlqErr).Error("failed to store unmarshal error in DLQ")
			}
			return fmt.Errorf("failed to unmarshal event: %w", err)
		}

		logger.WithFields(logrus.Fields{
			"payment_id": event.PaymentID,
			"order_id":   event.OrderID,
			"amount":     event.Amount,
			"status":     event.Status,
		}).Info("processing payment event")

		// Process payment
		if err := processPayment(ctx, db, event, metrics); err != nil {
			// Store in DLQ
			if dlqErr := dlq.StoreFailedEvent(ctx, "payment-events", event, err.Error()); dlqErr != nil {
				logger.WithError(dlqErr).Error("failed to store event in DLQ")
			}
			metrics.RecordEventFailed("payment-events", "payment-consumer", "processing_error")
			return fmt.Errorf("failed to process payment: %w", err)
		}

		metrics.RecordEventProcessed("payment-events", "payment-consumer", time.Since(start))
		return nil
	}

	consumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		"payment-consumer-group",
		[]string{"payment-events"},
		handler,
		logger,
	)
	if err != nil {
		logger.WithError(err).Fatal("failed to create Kafka consumer")
	}
	defer consumer.Close()

	// Setup metrics endpoint
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		http.ListenAndServe(fmt.Sprintf(":%d", cfg.Ports.PaymentConsumer), nil)
	}()

	// Update DLQ count periodically
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				ctx := context.Background()
				count, err := dlq.GetDLQCount(ctx, "payment-events")
				if err != nil {
					logger.WithError(err).Warn("failed to get DLQ count")
				} else {
					metrics.UpdateDLQCount("payment-events", float64(count))
				}
			}
		}
	}()

	// Start consumer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		if err := consumer.Start(ctx); err != nil {
			logger.WithError(err).Fatal("consumer error")
		}
	}()

	logger.Info("payment consumer service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down payment consumer service")
	cancel()
}

func processPayment(ctx context.Context, db *database.DB, event PaymentEvent, metrics *observability.Metrics) error {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("insert", "payments", time.Since(start))
	}()

	// Simulate payment processing
	// In a real system, this would call a payment gateway
	// Business rule: payments over 10000 are rejected
	if event.Amount > 10000 {
		return fmt.Errorf("payment rejected: amount %v exceeds maximum limit of 10000", event.Amount)
	}

	paymentStatus := "completed"
	transactionID := sql.NullString{
		String: fmt.Sprintf("txn-%s", event.PaymentID),
		Valid:  true,
	}

	_, err := db.ExecContext(ctx,
		`INSERT INTO payments (id, order_id, amount, status, payment_method, transaction_id, created_at, updated_at)
		 VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8)`,
		sql.Named("p1", event.PaymentID),
		sql.Named("p2", event.OrderID),
		sql.Named("p3", event.Amount),
		sql.Named("p4", paymentStatus),
		sql.Named("p5", event.PaymentMethod),
		sql.Named("p6", transactionID),
		sql.Named("p7", event.Timestamp),
		sql.Named("p8", time.Now()),
	)

	if err != nil {
		return fmt.Errorf("database error: %w", err)
	}

	return nil
}

