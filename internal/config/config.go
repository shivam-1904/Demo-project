package config

import (
	"fmt"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

type Config struct {
	Kafka KafkaConfig
	DB    DatabaseConfig
	Redis RedisConfig
	Ports ServicePorts
	Log   LogConfig
}

type KafkaConfig struct {
	Brokers []string
}

type DatabaseConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
}

type RedisConfig struct {
	Host     string
	Port     int
	Password string
}

type ServicePorts struct {
	UserService        int
	OrderService       int
	PaymentProducer    int
	InventoryService   int
	PaymentConsumer    int
	NotificationService int
	APIService         int
}

type LogConfig struct {
	Level string
}

func Load() (*Config, error) {
	// Try to load .env file, but don't fail if it doesn't exist
	_ = godotenv.Load()

	cfg := &Config{
		Kafka: KafkaConfig{
			Brokers: getStringSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
		},
		DB: DatabaseConfig{
			Host:     getString("DB_HOST", "localhost"),
			Port:     getInt("DB_PORT", 1433),
			User:     getString("DB_USER", "sa"),
			Password: getString("DB_PASSWORD", "YourStrong@Passw0rd"),
			Database: getString("DB_NAME", "eventdb"),
		},
		Redis: RedisConfig{
			Host:     getString("REDIS_HOST", "localhost"),
			Port:     getInt("REDIS_PORT", 6379),
			Password: getString("REDIS_PASSWORD", ""),
		},
		Ports: ServicePorts{
			UserService:         getInt("USER_SERVICE_PORT", 8001),
			OrderService:        getInt("ORDER_SERVICE_PORT", 8002),
			PaymentProducer:     getInt("PAYMENT_PRODUCER_PORT", 8003),
			InventoryService:    getInt("INVENTORY_SERVICE_PORT", 8004),
			PaymentConsumer:     getInt("PAYMENT_CONSUMER_PORT", 8005),
			NotificationService: getInt("NOTIFICATION_SERVICE_PORT", 8006),
			APIService:          getInt("API_SERVICE_PORT", 8080),
		},
		Log: LogConfig{
			Level: getString("LOG_LEVEL", "info"),
		},
	}

	return cfg, nil
}

func (c *DatabaseConfig) ConnectionString() string {
	return fmt.Sprintf("server=%s;user id=%s;password=%s;port=%d;database=%s;encrypt=disable",
		c.Host, c.User, c.Password, c.Port, c.Database)
}

func getString(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getStringSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		return []string{value}
	}
	return defaultValue
}

