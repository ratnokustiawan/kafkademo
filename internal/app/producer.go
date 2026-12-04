package app

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"

	"KafkaDemo/internal/config"
)

// Producer publishes messages to Kafka in a loop until the context is
// cancelled (SIGINT / SIGTERM).
type Producer struct {
	cfg    config.Config
	logger watermill.LoggerAdapter
}

// NewProducer creates a producer bound to the given configuration.
func NewProducer(cfg config.Config, logger watermill.LoggerAdapter) *Producer {
	return &Producer{cfg: cfg, logger: logger}
}

// Run blocks and publishes one message every cfg.PublishInterval.
// It returns nil when the context is cancelled (normal shutdown).
func (p *Producer) Run(ctx context.Context) error {
	if err := waitForBrokers(ctx, p.cfg.Brokers, p.cfg.ClientID, p.cfg.ConnectTimeout, p.logger); err != nil {
		return fmt.Errorf("wait for kafka: %w", err)
	}

	saramaCfg := newSaramaConfig(p.cfg.ClientID)
	// watermill-kafka uses the synchronous sarama producer.
	saramaCfg.Producer.Return.Successes = true
	saramaCfg.Producer.Retry.Max = 10
	saramaCfg.Producer.Retry.Backoff = time.Second

	publisher, err := kafka.NewPublisher(kafka.PublisherConfig{
		Brokers:               p.cfg.Brokers,
		OverwriteSaramaConfig: saramaCfg,
	}, p.logger)
	if err != nil {
		return fmt.Errorf("create publisher: %w", err)
	}
	defer func() {
		if err := publisher.Close(); err != nil {
			p.logger.Error("closing publisher failed", err, nil)
		}
	}()

	hostname, _ := os.Hostname()
	logger := p.logger.With(watermill.LogFields{
		"component": "producer",
		"topic":     p.cfg.Topic,
		"brokers":   p.cfg.Brokers,
	})
	logger.Info("producer started", watermill.LogFields{
		"publish_interval": p.cfg.PublishInterval.String(),
	})

	ticker := time.NewTicker(p.cfg.PublishInterval)
	defer ticker.Stop()

	var seq int64
	published := 0

	for {
		select {
		case <-ctx.Done():
			logger.Info("producer stopping", watermill.LogFields{"published": published})
			return nil

		case <-ticker.C:
			seq++
			msg, err := buildMessage(seq, hostname)
			if err != nil {
				logger.Error("building message failed", err, watermill.LogFields{"seq": seq})
				continue
			}

			// Publish blocks until the broker acknowledges the message.
			if err := publisher.Publish(p.cfg.Topic, msg); err != nil {
				logger.Error("publish failed", err, watermill.LogFields{"seq": seq})
				continue
			}

			published++

			if p.cfg.Debug {
				logger.Info("message published", watermill.LogFields{
					"seq":          seq,
					"message_uuid": msg.UUID,
				})
			}
		}
	}
}

// buildMessage creates the watermill message that is sent to Kafka.
func buildMessage(seq int64, hostname string) (*message.Message, error) {
	payload, err := json.Marshal(Event{
		Seq:       seq,
		Timestamp: time.Now().UTC(),
		Producer:  hostname,
		Message:   "hello kafka #" + strconv.FormatInt(seq, 10),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}

	msg := message.NewMessage(watermill.NewShortUUID(), payload)
	msg.Metadata.Set("seq", strconv.FormatInt(seq, 10))
	msg.Metadata.Set("content-type", "application/json")

	return msg, nil
}
