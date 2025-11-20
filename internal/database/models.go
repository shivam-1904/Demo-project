package database

import (
	"database/sql"
	"time"
)

// Order represents an order in the database
type Order struct {
	ID          string
	UserID      string
	ProductID   string
	Quantity    int
	Status      string
	TotalAmount float64
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// Payment represents a payment in the database
type Payment struct {
	ID            string
	OrderID       string
	Amount        float64
	Status        string
	PaymentMethod string
	TransactionID sql.NullString
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Inventory represents inventory in the database
type Inventory struct {
	ProductID string
	Quantity  int
	UpdatedAt time.Time
}

// Notification represents a notification log
type Notification struct {
	ID        string
	UserID    string
	Type      string
	Message   string
	Status    string
	CreatedAt time.Time
}

