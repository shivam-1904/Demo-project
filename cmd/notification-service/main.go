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
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
)

type UserEvent struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	UserID    string    `json:"user_id"`
	Email     string    `json:"email"`
	Action    string    `json:"action"`
	Timestamp time.Time `json:"timestamp"`
}

type OrderEvent struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	OrderID     string    `json:"order_id"`
	UserID      string    `json:"user_id"`
	ProductID   string    `json:"product_id"`
	Quantity    int       `json:"quantity"`
	TotalAmount float64   `json:"total_amount"`
	Status      string    `json:"status"`
	Timestamp   time.Time `json:"timestamp"`
}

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
	logger.Info("starting notification service")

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

	// Initialize Kafka consumer for all event types
	handler := func(ctx context.Context, eventBytes []byte) error {
		start := time.Now()

		// Try to determine event type
		var baseEvent struct {
			EventType string `json:"event_type"`
		}
		if err := json.Unmarshal(eventBytes, &baseEvent); err != nil {
			metrics.RecordEventFailed("unknown", "notification-service", "unmarshal_error")
			// Store invalid JSON in DLQ
			var rawEvent map[string]interface{}
			json.Unmarshal(eventBytes, &rawEvent) // Try to parse as generic map
			if dlqErr := dlq.StoreFailedEvent(ctx, "unknown", rawEvent, fmt.Sprintf("failed to unmarshal event: %v", err)); dlqErr != nil {
				logger.WithError(dlqErr).Error("failed to store unmarshal error in DLQ")
			}
			return fmt.Errorf("failed to determine event type: %w", err)
		}

		topic := "unknown"
		switch baseEvent.EventType {
		case "user_event":
			topic = "user-events"
		case "order_event":
			topic = "order-events"
		case "payment_event":
			topic = "payment-events"
		}

		metrics.RecordEventConsumed(topic, "notification-service")

		// Process notification based on event type
		if err := processNotification(ctx, db, eventBytes, baseEvent.EventType, metrics); err != nil {
			// Store in DLQ
			if dlqErr := dlq.StoreFailedEvent(ctx, topic, json.RawMessage(eventBytes), err.Error()); dlqErr != nil {
				logger.WithError(dlqErr).Error("failed to store event in DLQ")
			}
			metrics.RecordEventFailed(topic, "notification-service", "processing_error")
			return fmt.Errorf("failed to process notification: %w", err)
		}

		metrics.RecordEventProcessed(topic, "notification-service", time.Since(start))
		return nil
	}

	consumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		"notification-service-group",
		[]string{"user-events", "order-events", "payment-events"},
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
		http.ListenAndServe(fmt.Sprintf(":%d", cfg.Ports.NotificationService), nil)
	}()

	// Update DLQ count periodically
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				ctx := context.Background()
				topics := []string{"user-events", "order-events", "payment-events"}
				for _, topic := range topics {
					count, err := dlq.GetDLQCount(ctx, topic)
					if err != nil {
						logger.WithError(err).Warnf("failed to get DLQ count for %s", topic)
					} else {
						metrics.UpdateDLQCount(topic, float64(count))
					}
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

	logger.Info("notification service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down notification service")
	cancel()
}

func processNotification(ctx context.Context, db *database.DB, eventBytes []byte, eventType string, metrics *observability.Metrics) error {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("insert", "notifications", time.Since(start))
	}()

	var userID, message, notificationType string

	switch eventType {
	case "user_event":
		var event UserEvent
		if err := json.Unmarshal(eventBytes, &event); err != nil {
			return err
		}
		userID = event.UserID
		notificationType = "user"
		message = fmt.Sprintf("User %s: %s", event.Email, event.Action)

	case "order_event":
		var event OrderEvent
		if err := json.Unmarshal(eventBytes, &event); err != nil {
			return err
		}
		userID = event.UserID
		notificationType = "order"
		message = fmt.Sprintf("Order %s: %s (Amount: $%.2f)", event.OrderID, event.Status, event.TotalAmount)

	case "payment_event":
		var event PaymentEvent
		if err := json.Unmarshal(eventBytes, &event); err != nil {
			return err
		}
		userID = event.OrderID // Using order ID as user identifier
		notificationType = "payment"
		message = fmt.Sprintf("Payment %s: %s (Amount: $%.2f)", event.PaymentID, event.Status, event.Amount)

	default:
		return fmt.Errorf("unknown event type: %s", eventType)
	}

	// In a real system, this would send email/SMS
	// For now, we just log it
	logger := logrus.WithFields(logrus.Fields{
		"user_id": userID,
		"type":    notificationType,
		"message": message,
	})
	logger.Info("sending notification")

	// Store notification in database
	_, err := db.ExecContext(ctx,
		`INSERT INTO notifications (id, user_id, type, message, status, created_at)
		 VALUES (@p1, @p2, @p3, @p4, @p5, @p6)`,
		sql.Named("p1", uuid.New().String()),
		sql.Named("p2", userID),
		sql.Named("p3", notificationType),
		sql.Named("p4", message),
		sql.Named("p5", "sent"),
		sql.Named("p6", time.Now()),
	)

	return err
}

