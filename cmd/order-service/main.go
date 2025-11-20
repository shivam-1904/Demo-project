package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/event-driven-microservices/internal/config"
	"github.com/event-driven-microservices/internal/kafka"
	"github.com/event-driven-microservices/internal/observability"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type OrderEvent struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	OrderID     string    `json:"order_id"`
	UserID      string    `json:"user_id"`
	ProductID   string    `json:"product_id"`
	Quantity    int       `json:"quantity"`
	TotalAmount float64   `json:"total_amount"`
	Status      string    `json:"status"` // "created", "updated", "cancelled"
	Timestamp   time.Time `json:"timestamp"`
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}

	logger := observability.NewLogger(cfg.Log.Level)
	logger.Info("starting order service")

	// Initialize Kafka producer
	producer, err := kafka.NewProducer(cfg.Kafka.Brokers, logger)
	if err != nil {
		logger.WithError(err).Fatal("failed to create Kafka producer")
	}
	defer producer.Close()

	metrics := observability.NewMetrics()

	// Setup HTTP server
	router := gin.Default()
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	router.POST("/orders", func(c *gin.Context) {
		var req struct {
			UserID    string  `json:"user_id"`
			ProductID string  `json:"product_id"`
			Quantity  int     `json:"quantity"`
			Amount    float64 `json:"amount"`
		}

		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		event := OrderEvent{
			EventID:     uuid.New().String(),
			EventType:   "order_event",
			OrderID:     uuid.New().String(),
			UserID:      req.UserID,
			ProductID:   req.ProductID,
			Quantity:    req.Quantity,
			TotalAmount: req.Amount,
			Status:      "created",
			Timestamp:   time.Now(),
		}

		if err := producer.Publish("order-events", event); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		metrics.RecordEventPublished("order-events", "order-service")
		c.JSON(http.StatusOK, gin.H{"message": "order created", "event": event})
	})

	router.PUT("/orders/:orderID", func(c *gin.Context) {
		orderID := c.Param("orderID")
		status := c.Query("status")
		if status == "" {
			status = "updated"
		}

		event := OrderEvent{
			EventID:   uuid.New().String(),
			EventType: "order_event",
			OrderID:   orderID,
			Status:    status,
			Timestamp: time.Now(),
		}

		if err := producer.Publish("order-events", event); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		metrics.RecordEventPublished("order-events", "order-service")
		c.JSON(http.StatusOK, gin.H{"message": "order updated", "event": event})
	})

	// Start server
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Ports.OrderService),
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.WithError(err).Fatal("failed to start server")
		}
	}()

	logger.WithField("port", cfg.Ports.OrderService).Info("order service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down order service")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.WithError(err).Error("server forced to shutdown")
	}
}

