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

type UserEvent struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	UserID    string    `json:"user_id"`
	Email     string    `json:"email"`
	Action    string    `json:"action"` // "registered", "updated", "deleted"
	Timestamp time.Time `json:"timestamp"`
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}

	logger := observability.NewLogger(cfg.Log.Level)
	logger.Info("starting user service")

	// Initialize Kafka producer
	producer, err := kafka.NewProducer(cfg.Kafka.Brokers, logger)
	if err != nil {
		logger.WithError(err).Fatal("failed to create Kafka producer")
	}
	defer producer.Close()

	metrics := observability.NewMetrics()

	// Setup HTTP server for health checks and triggering events
	router := gin.Default()
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// Endpoint to simulate user events
	router.POST("/users/:userID/register", func(c *gin.Context) {
		userID := c.Param("userID")
		email := c.Query("email")
		if email == "" {
			email = fmt.Sprintf("user%s@example.com", userID)
		}

		event := UserEvent{
			EventID:   uuid.New().String(),
			EventType: "user_event",
			UserID:    userID,
			Email:     email,
			Action:    "registered",
			Timestamp: time.Now(),
		}

		if err := producer.Publish("user-events", event); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		metrics.RecordEventPublished("user-events", "user-service")
		c.JSON(http.StatusOK, gin.H{"message": "user registered", "event": event})
	})

	router.POST("/users/:userID/update", func(c *gin.Context) {
		userID := c.Param("userID")
		email := c.Query("email")
		if email == "" {
			email = fmt.Sprintf("user%s@example.com", userID)
		}

		event := UserEvent{
			EventID:   uuid.New().String(),
			EventType: "user_event",
			UserID:    userID,
			Email:     email,
			Action:    "updated",
			Timestamp: time.Now(),
		}

		if err := producer.Publish("user-events", event); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		metrics.RecordEventPublished("user-events", "user-service")
		c.JSON(http.StatusOK, gin.H{"message": "user updated", "event": event})
	})

	// Start server
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Ports.UserService),
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.WithError(err).Fatal("failed to start server")
		}
	}()

	logger.WithField("port", cfg.Ports.UserService).Info("user service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down user service")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.WithError(err).Error("server forced to shutdown")
	}
}

