package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "github.com/microsoft/go-mssqldb"
	"github.com/sirupsen/logrus"
)

func main() {
	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{})

	// Load connection string from environment
	connStr := os.Getenv("DB_CONNECTION_STRING")
	var host, port, user, password, database string
	
	if connStr == "" {
		// Build from individual env vars
		host = getEnv("DB_HOST", "localhost")
		port = getEnv("DB_PORT", "1433")
		user = getEnv("DB_USER", "sa")
		password = getEnv("DB_PASSWORD", "YourStrong@Passw0rd")
		database = getEnv("DB_NAME", "eventdb")

		// First, connect to master database to create eventdb if it doesn't exist
		masterConnStr := fmt.Sprintf("server=%s;user id=%s;password=%s;port=%s;database=master;encrypt=disable",
			host, user, password, port)
		
		masterDb, err := sql.Open("sqlserver", masterConnStr)
		if err != nil {
			logger.WithError(err).Fatal("failed to open master database")
		}
		defer masterDb.Close()

		if err := masterDb.Ping(); err != nil {
			logger.WithError(err).Fatal("failed to ping master database")
		}

		// Create database if it doesn't exist
		createDbQuery := fmt.Sprintf("IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = '%s') CREATE DATABASE %s", database, database)
		if _, err := masterDb.Exec(createDbQuery); err != nil {
			logger.WithError(err).Fatal("failed to create database")
		}
		logger.Infof("database %s ensured", database)

		// Now build connection string to target database
		connStr = fmt.Sprintf("server=%s;user id=%s;password=%s;port=%s;database=%s;encrypt=disable",
			host, user, password, port, database)
	}

	db, err := sql.Open("sqlserver", connStr)
	if err != nil {
		logger.WithError(err).Fatal("failed to open database")
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		logger.WithError(err).Fatal("failed to ping database")
	}

	logger.Info("connected to database")

	// Read migration file
	migrationPath := filepath.Join("..", "..", "migrations", "001_initial_schema.sql")
	if _, err := os.Stat(migrationPath); os.IsNotExist(err) {
		// Try alternative path
		migrationPath = "migrations/001_initial_schema.sql"
	}

	sqlBytes, err := os.ReadFile(migrationPath)
	if err != nil {
		logger.WithError(err).Fatal("failed to read migration file")
	}

	// Split by GO statements (SQL Server batch separator)
	statements := strings.Split(string(sqlBytes), "GO")

	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if strings.HasPrefix(stmt, "--") && !strings.Contains(stmt, "\n") {
			continue
		}

		logger.Infof("executing statement %d", i+1)
		if _, err := db.Exec(stmt); err != nil {
			logger.WithError(err).Errorf("failed to execute statement %d: %s", i+1, stmt[:min(100, len(stmt))])
			// Continue with other statements
		}
	}

	logger.Info("migrations completed")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

