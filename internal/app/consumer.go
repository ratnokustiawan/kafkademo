package app

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/IBM/sarama"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"

	"KafkaDemo/internal/config"
)

// Consumer subscribes to a Kafka topic and processes messages until the
// context is cancelled (SIGINT / SIGTERM).
type Consumer struct {
	cfg    config.Config
	logger watermill.LoggerAdapter
}

// NewConsumer creates a consumer bound to the given configuration.
func NewConsumer(cfg config.Config, logger watermill.LoggerAdapter) *Consumer {
	return &Consumer{cfg: cfg, logger: logger}
}

// Run blocks until the context is cancelled (normal shutdown).
func (c *Consumer) Run(ctx context.Context) error {
	if err := waitForBrokers(ctx, c.cfg.Brokers, c.cfg.ClientID, c.cfg.ConnectTimeout, c.logger); err != nil {
		return fmt.Errorf("wait for kafka: %w", err)
	}

	saramaCfg := newSaramaConfig(c.cfg.ClientID)
	saramaCfg.Consumer.Return.Errors = true
	// A brand new consumer group starts from the beginning of the topic so
	// the demo shows messages that were produced before the consumer started.
	saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	subscriber, err := kafka.NewSubscriber(kafka.SubscriberConfig{
		Brokers:               c.cfg.Brokers,
		ConsumerGroup:         c.cfg.ConsumerGroup,
		OverwriteSaramaConfig: saramaCfg,
	}, c.logger)
	if err != nil {
		return fmt.Errorf("create subscriber: %w", err)
	}
	defer func() {
		if err := subscriber.Close(); err != nil {
			c.logger.Error("closing subscriber failed", err, nil)
		}
	}()

	logger := c.logger.With(watermill.LogFields{
		"component":      "consumer",
		"topic":          c.cfg.Topic,
		"consumer_group": c.cfg.ConsumerGroup,
	})
	logger.Info("consumer started", watermill.LogFields{"brokers": c.cfg.Brokers})

	messages, err := subscriber.Subscribe(ctx, c.cfg.Topic)
	if err != nil {
		return fmt.Errorf("subscribe to %q: %w", c.cfg.Topic, err)
	}

	consumed := 0

	for {
		select {
		case <-ctx.Done():
			logger.Info("consumer stopping", watermill.LogFields{"consumed": consumed})
			return nil

		case msg, ok := <-messages:
			if !ok {
				// Channel closed by the subscriber (shutdown or fatal error).
				logger.Info("message channel closed, consumer stopping", watermill.LogFields{"consumed": consumed})
				return nil
			}

			c.handle(msg, logger)
			consumed++
		}
	}
}

// handle processes a single message and acknowledges it.
func (c *Consumer) handle(msg *message.Message, logger watermill.LoggerAdapter) {
	fields := watermill.LogFields{
		"message_uuid": msg.UUID,
		"seq":          msg.Metadata.Get("seq"),
	}

	var evt Event
	if err := json.Unmarshal(msg.Payload, &evt); err != nil {
		// Poison message: acknowledge it so it is not redelivered forever.
		logger.Error("invalid payload, message dropped", err, fields)
		msg.Ack()
		return
	}

	fields["producer"] = evt.Producer
	fields["timestamp"] = evt.Timestamp.Format(time.RFC3339)
	fields["message"] = evt.Message

	logger.Info("message consumed", fields)

	// Acknowledge the message so the offset is committed.
	msg.Ack()
}
