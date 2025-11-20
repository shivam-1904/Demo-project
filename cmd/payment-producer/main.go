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

type PaymentEvent struct {
	EventID      string    `json:"event_id"`
	EventType    string    `json:"event_type"`
	PaymentID    string    `json:"payment_id"`
	OrderID      string    `json:"order_id"`
	Amount       float64   `json:"amount"`
	Status       string    `json:"status"` // "initiated", "completed", "failed"
	PaymentMethod string   `json:"payment_method"`
	Timestamp    time.Time `json:"timestamp"`
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}

	logger := observability.NewLogger(cfg.Log.Level)
	logger.Info("starting payment producer service")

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

	router.POST("/payments", func(c *gin.Context) {
		var req struct {
			OrderID       string  `json:"order_id"`
			Amount        float64 `json:"amount"`
			PaymentMethod string  `json:"payment_method"`
		}

		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		if req.PaymentMethod == "" {
			req.PaymentMethod = "credit_card"
		}

		event := PaymentEvent{
			EventID:       uuid.New().String(),
			EventType:     "payment_event",
			PaymentID:     uuid.New().String(),
			OrderID:       req.OrderID,
			Amount:        req.Amount,
			Status:        "initiated",
			PaymentMethod: req.PaymentMethod,
			Timestamp:     time.Now(),
		}

		if err := producer.Publish("payment-events", event); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		metrics.RecordEventPublished("payment-events", "payment-producer")
		c.JSON(http.StatusOK, gin.H{"message": "payment initiated", "event": event})
	})

	// Start server
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Ports.PaymentProducer),
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.WithError(err).Fatal("failed to start server")
		}
	}()

	logger.WithField("port", cfg.Ports.PaymentProducer).Info("payment producer service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down payment producer service")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.WithError(err).Error("server forced to shutdown")
	}
}

