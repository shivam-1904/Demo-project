package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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
	"net/http"
)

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

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}

	logger := observability.NewLogger(cfg.Log.Level)
	logger.Info("starting inventory service")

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
		metrics.RecordEventConsumed("order-events", "inventory-service")

		var event OrderEvent
		if err := json.Unmarshal(eventBytes, &event); err != nil {
			metrics.RecordEventFailed("order-events", "inventory-service", "unmarshal_error")
			// Store invalid JSON in DLQ
			var rawEvent map[string]interface{}
			json.Unmarshal(eventBytes, &rawEvent) // Try to parse as generic map
			if dlqErr := dlq.StoreFailedEvent(ctx, "order-events", rawEvent, fmt.Sprintf("failed to unmarshal event: %v", err)); dlqErr != nil {
				logger.WithError(dlqErr).Error("failed to store unmarshal error in DLQ")
			}
			return fmt.Errorf("failed to unmarshal event: %w", err)
		}

		logger.WithFields(logrus.Fields{
			"order_id":   event.OrderID,
			"product_id": event.ProductID,
			"quantity":   event.Quantity,
		}).Info("processing order event")

		// Process inventory update
		if err := updateInventory(ctx, db, event, metrics); err != nil {
			// Store in DLQ
			if dlqErr := dlq.StoreFailedEvent(ctx, "order-events", event, err.Error()); dlqErr != nil {
				logger.WithError(dlqErr).Error("failed to store event in DLQ")
			}
			metrics.RecordEventFailed("order-events", "inventory-service", "processing_error")
			return fmt.Errorf("failed to update inventory: %w", err)
		}

		metrics.RecordEventProcessed("order-events", "inventory-service", time.Since(start))
		return nil
	}

	consumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		"inventory-service-group",
		[]string{"order-events"},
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
		http.ListenAndServe(fmt.Sprintf(":%d", cfg.Ports.InventoryService), nil)
	}()

	// Update DLQ count periodically
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				ctx := context.Background()
				count, err := dlq.GetDLQCount(ctx, "order-events")
				if err != nil {
					logger.WithError(err).Warn("failed to get DLQ count")
				} else {
					metrics.UpdateDLQCount("order-events", float64(count))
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

	logger.Info("inventory service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down inventory service")
	cancel()
}

func updateInventory(ctx context.Context, db *database.DB, event OrderEvent, metrics *observability.Metrics) error {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("update", "inventory", time.Since(start))
	}()

	// Check if product exists in inventory
	var currentQuantity int
	err := db.QueryRowContext(ctx,
		"SELECT quantity FROM inventory WHERE product_id = @p1",
		sql.Named("p1", event.ProductID),
	).Scan(&currentQuantity)

	if err == sql.ErrNoRows {
		// Insert new inventory record
		_, err = db.ExecContext(ctx,
			"INSERT INTO inventory (product_id, quantity, updated_at) VALUES (@p1, @p2, @p3)",
			sql.Named("p1", event.ProductID),
			sql.Named("p2", -event.Quantity), // Negative because we're reducing inventory
			sql.Named("p3", time.Now()),
		)
	} else if err == nil {
		// Update existing inventory
		_, err = db.ExecContext(ctx,
			"UPDATE inventory SET quantity = quantity - @p1, updated_at = @p2 WHERE product_id = @p3",
			sql.Named("p1", event.Quantity),
			sql.Named("p2", time.Now()),
			sql.Named("p3", event.ProductID),
		)
	}

	if err != nil {
		return fmt.Errorf("database error: %w", err)
	}

	// Also store the order
	_, err = db.ExecContext(ctx,
		`INSERT INTO orders (id, user_id, product_id, quantity, status, total_amount, created_at, updated_at)
		 VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8)`,
		sql.Named("p1", event.OrderID),
		sql.Named("p2", event.UserID),
		sql.Named("p3", event.ProductID),
		sql.Named("p4", event.Quantity),
		sql.Named("p5", event.Status),
		sql.Named("p6", event.TotalAmount),
		sql.Named("p7", event.Timestamp),
		sql.Named("p8", time.Now()),
	)

	return err
}

