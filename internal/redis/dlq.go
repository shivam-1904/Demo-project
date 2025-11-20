package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/sirupsen/logrus"
)

type DLQ struct {
	client *redis.Client
	logger *logrus.Logger
}

func New(host string, port int, password string, logger *logrus.Logger) (*DLQ, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%d", host, port),
		Password: password,
		DB:       0,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	logger.Info("Redis DLQ connection established")

	return &DLQ{
		client: client,
		logger: logger,
	}, nil
}

func (d *DLQ) StoreFailedEvent(ctx context.Context, topic string, event interface{}, errorMsg string) error {
	failedEvent := map[string]interface{}{
		"topic":     topic,
		"event":     event,
		"error":     errorMsg,
		"timestamp": time.Now().Unix(),
	}

	eventBytes, err := json.Marshal(failedEvent)
	if err != nil {
		return fmt.Errorf("failed to marshal failed event: %w", err)
	}

	key := fmt.Sprintf("dlq:%s:%d", topic, time.Now().UnixNano())
	if err := d.client.Set(ctx, key, eventBytes, 0).Err(); err != nil {
		return fmt.Errorf("failed to store event in DLQ: %w", err)
	}

	// Also add to a list for easy retrieval
	listKey := fmt.Sprintf("dlq:list:%s", topic)
	if err := d.client.LPush(ctx, listKey, key).Err(); err != nil {
		d.logger.WithError(err).Warn("failed to add event to DLQ list")
	}

	d.logger.WithFields(logrus.Fields{
		"topic": topic,
		"key":   key,
	}).Warn("event stored in DLQ")

	return nil
}

func (d *DLQ) GetFailedEvents(ctx context.Context, topic string, limit int64) ([]map[string]interface{}, error) {
	listKey := fmt.Sprintf("dlq:list:%s", topic)
	keys, err := d.client.LRange(ctx, listKey, 0, limit-1).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get DLQ keys: %w", err)
	}

	var events []map[string]interface{}
	for _, key := range keys {
		eventBytes, err := d.client.Get(ctx, key).Bytes()
		if err != nil {
			d.logger.WithError(err).Warnf("failed to get event %s", key)
			continue
		}

		var event map[string]interface{}
		if err := json.Unmarshal(eventBytes, &event); err != nil {
			d.logger.WithError(err).Warnf("failed to unmarshal event %s", key)
			continue
		}

		events = append(events, event)
	}

	return events, nil
}

func (d *DLQ) GetDLQCount(ctx context.Context, topic string) (int64, error) {
	listKey := fmt.Sprintf("dlq:list:%s", topic)
	return d.client.LLen(ctx, listKey).Result()
}

func (d *DLQ) Close() error {
	return d.client.Close()
}

