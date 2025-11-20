package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/event-driven-microservices/internal/config"
	"github.com/event-driven-microservices/internal/database"
	"github.com/event-driven-microservices/internal/observability"
	"github.com/event-driven-microservices/internal/redis"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}

	logger := observability.NewLogger(cfg.Log.Level)
	logger.Info("starting API service")

	// Initialize database
	db, err := database.New(cfg.DB.ConnectionString(), logger)
	if err != nil {
		logger.WithError(err).Fatal("failed to connect to database")
	}
	defer db.Close()

	// Initialize Redis for DLQ queries
	dlq, err := redis.New(cfg.Redis.Host, cfg.Redis.Port, cfg.Redis.Password, logger)
	if err != nil {
		logger.WithError(err).Fatal("failed to connect to Redis")
	}
	defer dlq.Close()

	metrics := observability.NewMetrics()

	// Setup router
	router := gin.Default()
	router.Use(gin.Recovery())

	// Health check
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})

	// Metrics endpoint
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// Orders endpoint
	router.GET("/orders", func(c *gin.Context) {
		start := time.Now()
		limit := 100
		if l := c.Query("limit"); l != "" {
			if parsed, err := strconv.Atoi(l); err == nil {
				limit = parsed
			}
		}

		orders, err := getOrders(c.Request.Context(), db, limit, metrics)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"orders": orders,
			"count":  len(orders),
			"latency_ms": time.Since(start).Milliseconds(),
		})
	})

	router.GET("/orders/:id", func(c *gin.Context) {
		orderID := c.Param("id")
		order, err := getOrderByID(c.Request.Context(), db, orderID, metrics)
		if err != nil {
			if err == sql.ErrNoRows {
				c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, order)
	})

	// Payments endpoint
	router.GET("/payments", func(c *gin.Context) {
		start := time.Now()
		limit := 100
		if l := c.Query("limit"); l != "" {
			if parsed, err := strconv.Atoi(l); err == nil {
				limit = parsed
			}
		}

		payments, err := getPayments(c.Request.Context(), db, limit, metrics)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"payments": payments,
			"count":    len(payments),
			"latency_ms": time.Since(start).Milliseconds(),
		})
	})

	router.GET("/payments/:id", func(c *gin.Context) {
		paymentID := c.Param("id")
		payment, err := getPaymentByID(c.Request.Context(), db, paymentID, metrics)
		if err != nil {
			if err == sql.ErrNoRows {
				c.JSON(http.StatusNotFound, gin.H{"error": "payment not found"})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, payment)
	})

	// Inventory endpoint
	router.GET("/inventory", func(c *gin.Context) {
		inventory, err := getInventory(c.Request.Context(), db, metrics)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"inventory": inventory,
			"count":     len(inventory),
		})
	})

	// DLQ endpoint
	router.GET("/dlq/:topic", func(c *gin.Context) {
		topic := c.Param("topic")
		limit := int64(50)
		if l := c.Query("limit"); l != "" {
			if parsed, err := strconv.ParseInt(l, 10, 64); err == nil {
				limit = parsed
			}
		}

		events, err := dlq.GetFailedEvents(c.Request.Context(), topic, limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		count, _ := dlq.GetDLQCount(c.Request.Context(), topic)

		c.JSON(http.StatusOK, gin.H{
			"topic":      topic,
			"total_count": count,
			"events":     events,
		})
	})

	// Start server
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Ports.APIService),
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.WithError(err).Fatal("failed to start server")
		}
	}()

	logger.WithField("port", cfg.Ports.APIService).Info("API service started")

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down API service")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.WithError(err).Error("server forced to shutdown")
	}
}

func getOrders(ctx context.Context, db *database.DB, limit int, metrics *observability.Metrics) ([]map[string]interface{}, error) {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("select", "orders", time.Since(start))
	}()

	rows, err := db.QueryContext(ctx,
		"SELECT TOP (@p1) id, user_id, product_id, quantity, status, total_amount, created_at, updated_at FROM orders ORDER BY created_at DESC",
		sql.Named("p1", limit),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []map[string]interface{}
	for rows.Next() {
		var order struct {
			ID          string
			UserID      string
			ProductID   string
			Quantity    int
			Status      string
			TotalAmount float64
			CreatedAt   time.Time
			UpdatedAt   time.Time
		}

		if err := rows.Scan(&order.ID, &order.UserID, &order.ProductID, &order.Quantity,
			&order.Status, &order.TotalAmount, &order.CreatedAt, &order.UpdatedAt); err != nil {
			return nil, err
		}

		orderMap := map[string]interface{}{
			"id":           order.ID,
			"user_id":      order.UserID,
			"product_id":   order.ProductID,
			"quantity":     order.Quantity,
			"status":       order.Status,
			"total_amount": order.TotalAmount,
			"created_at":   order.CreatedAt,
			"updated_at":   order.UpdatedAt,
		}
		orders = append(orders, orderMap)
	}

	return orders, rows.Err()
}

func getOrderByID(ctx context.Context, db *database.DB, orderID string, metrics *observability.Metrics) (map[string]interface{}, error) {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("select", "orders", time.Since(start))
	}()

	var order struct {
		ID          string
		UserID      string
		ProductID   string
		Quantity    int
		Status      string
		TotalAmount float64
		CreatedAt   time.Time
		UpdatedAt   time.Time
	}

	err := db.QueryRowContext(ctx,
		"SELECT id, user_id, product_id, quantity, status, total_amount, created_at, updated_at FROM orders WHERE id = @p1",
		sql.Named("p1", orderID),
	).Scan(&order.ID, &order.UserID, &order.ProductID, &order.Quantity,
		&order.Status, &order.TotalAmount, &order.CreatedAt, &order.UpdatedAt)

	if err != nil {
		return nil, err
	}

	return map[string]interface{}{
		"id":           order.ID,
		"user_id":      order.UserID,
		"product_id":   order.ProductID,
		"quantity":     order.Quantity,
		"status":       order.Status,
		"total_amount": order.TotalAmount,
		"created_at":   order.CreatedAt,
		"updated_at":   order.UpdatedAt,
	}, nil
}

func getPayments(ctx context.Context, db *database.DB, limit int, metrics *observability.Metrics) ([]map[string]interface{}, error) {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("select", "payments", time.Since(start))
	}()

	rows, err := db.QueryContext(ctx,
		"SELECT TOP (@p1) id, order_id, amount, status, payment_method, transaction_id, created_at, updated_at FROM payments ORDER BY created_at DESC",
		sql.Named("p1", limit),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var payments []map[string]interface{}
	for rows.Next() {
		var payment struct {
			ID            string
			OrderID       string
			Amount        float64
			Status        string
			PaymentMethod string
			TransactionID sql.NullString
			CreatedAt     time.Time
			UpdatedAt     time.Time
		}

		if err := rows.Scan(&payment.ID, &payment.OrderID, &payment.Amount, &payment.Status,
			&payment.PaymentMethod, &payment.TransactionID, &payment.CreatedAt, &payment.UpdatedAt); err != nil {
			return nil, err
		}

		paymentMap := map[string]interface{}{
			"id":             payment.ID,
			"order_id":      payment.OrderID,
			"amount":        payment.Amount,
			"status":        payment.Status,
			"payment_method": payment.PaymentMethod,
			"created_at":    payment.CreatedAt,
			"updated_at":    payment.UpdatedAt,
		}

		if payment.TransactionID.Valid {
			paymentMap["transaction_id"] = payment.TransactionID.String
		}

		payments = append(payments, paymentMap)
	}

	return payments, rows.Err()
}

func getPaymentByID(ctx context.Context, db *database.DB, paymentID string, metrics *observability.Metrics) (map[string]interface{}, error) {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("select", "payments", time.Since(start))
	}()

	var payment struct {
		ID            string
		OrderID       string
		Amount        float64
		Status        string
		PaymentMethod string
		TransactionID sql.NullString
		CreatedAt     time.Time
		UpdatedAt     time.Time
	}

	err := db.QueryRowContext(ctx,
		"SELECT id, order_id, amount, status, payment_method, transaction_id, created_at, updated_at FROM payments WHERE id = @p1",
		sql.Named("p1", paymentID),
	).Scan(&payment.ID, &payment.OrderID, &payment.Amount, &payment.Status,
		&payment.PaymentMethod, &payment.TransactionID, &payment.CreatedAt, &payment.UpdatedAt)

	if err != nil {
		return nil, err
	}

	result := map[string]interface{}{
		"id":             payment.ID,
		"order_id":      payment.OrderID,
		"amount":        payment.Amount,
		"status":        payment.Status,
		"payment_method": payment.PaymentMethod,
		"created_at":    payment.CreatedAt,
		"updated_at":    payment.UpdatedAt,
	}

	if payment.TransactionID.Valid {
		result["transaction_id"] = payment.TransactionID.String
	}

	return result, nil
}

func getInventory(ctx context.Context, db *database.DB, metrics *observability.Metrics) ([]map[string]interface{}, error) {
	start := time.Now()
	defer func() {
		metrics.RecordDBQuery("select", "inventory", time.Since(start))
	}()

	rows, err := db.QueryContext(ctx,
		"SELECT product_id, quantity, updated_at FROM inventory ORDER BY updated_at DESC",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var inventory []map[string]interface{}
	for rows.Next() {
		var inv struct {
			ProductID string
			Quantity  int
			UpdatedAt time.Time
		}

		if err := rows.Scan(&inv.ProductID, &inv.Quantity, &inv.UpdatedAt); err != nil {
			return nil, err
		}

		inventory = append(inventory, map[string]interface{}{
			"product_id": inv.ProductID,
			"quantity":   inv.Quantity,
			"updated_at": inv.UpdatedAt,
		})
	}

	return inventory, rows.Err()
}

