package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
)

type EventHandler func(ctx context.Context, event []byte) error

type Consumer struct {
	consumer sarama.ConsumerGroup
	logger   *logrus.Logger
	handler  EventHandler
	topics   []string
}

type consumerGroupHandler struct {
	handler EventHandler
	logger  *logrus.Logger
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				return nil
			}

			h.logger.WithFields(logrus.Fields{
				"topic":     message.Topic,
				"partition": message.Partition,
				"offset":    message.Offset,
			}).Debug("consuming message")

			if err := h.handler(ctx, message.Value); err != nil {
				h.logger.WithError(err).Error("failed to process message")
				// Message will be retried or sent to DLQ by the handler
				continue
			}

			session.MarkMessage(message, "")
		case <-ctx.Done():
			return nil
		}
	}
}

func NewConsumer(brokers []string, groupID string, topics []string, handler EventHandler, logger *logrus.Logger) (*Consumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRoundRobin()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Version = sarama.V2_6_0_0

	consumer, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer: %w", err)
	}

	return &Consumer{
		consumer: consumer,
		logger:   logger,
		handler:  handler,
		topics:   topics,
	}, nil
}

func (c *Consumer) Start(ctx context.Context) error {
	handler := &consumerGroupHandler{
		handler: c.handler,
		logger:  c.logger,
	}

	wg := &sync.WaitGroup{}
	wg.Add(1)

	go func() {
		defer wg.Done()
		for {
			if err := c.consumer.Consume(ctx, c.topics, handler); err != nil {
				c.logger.WithError(err).Error("error from consumer")
				return
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	// Handle errors
	go func() {
		for err := range c.consumer.Errors() {
			c.logger.WithError(err).Error("consumer error")
		}
	}()

	c.logger.WithField("topics", c.topics).Info("consumer started")
	wg.Wait()
	return nil
}

func (c *Consumer) Close() error {
	return c.consumer.Close()
}

// UnmarshalEvent is a helper to unmarshal events
func UnmarshalEvent(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

