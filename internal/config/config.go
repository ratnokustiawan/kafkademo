// Package config loads the runtime configuration shared by the producer and
// the consumer. Everything can be overridden through environment variables so
// the exact same binary works on the host and inside docker-compose.
package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

const (
	defaultBrokers       = "localhost:9092,localhost:9093,localhost:9094"
	defaultTopic         = "demo-topic"
	defaultConsumerGroup = "demo-consumer-group"
	defaultInterval      = "1s"
	defaultClientID      = "kafkademo"
)

// Config holds every knob used by the producer and the consumer.
type Config struct {
	// Brokers is the list of Kafka bootstrap servers.
	Brokers []string
	// Topic is the topic the app publishes to / consumes from.
	Topic string
	// ConsumerGroup is the Kafka consumer group id (consumer only).
	ConsumerGroup string
	// PublishInterval controls how often the producer emits a message.
	PublishInterval time.Duration
	// ClientID is reported to the brokers as the Kafka client id.
	ClientID string
	// Debug enables watermill debug level logs.
	Debug bool
	// ConnectTimeout is the maximum time we wait for the cluster to be up.
	ConnectTimeout time.Duration
}

// Load reads the configuration from the environment and validates it.
func Load() (Config, error) {
	cfg := Config{
		Brokers:        splitList(env("KAFKA_BROKERS", defaultBrokers)),
		Topic:          env("KAFKA_TOPIC", defaultTopic),
		ConsumerGroup:  env("KAFKA_CONSUMER_GROUP", defaultConsumerGroup),
		ClientID:       env("KAFKA_CLIENT_ID", defaultClientID),
		Debug:          strings.EqualFold(env("LOG_LEVEL", "info"), "debug"),
		ConnectTimeout: 60 * time.Second,
	}

	interval, err := time.ParseDuration(env("PUBLISH_INTERVAL", defaultInterval))
	if err != nil {
		return Config{}, fmt.Errorf("invalid PUBLISH_INTERVAL: %w", err)
	}
	cfg.PublishInterval = interval

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// Validate makes sure the configuration is usable.
func (c Config) Validate() error {
	if len(c.Brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}
	if c.Topic == "" {
		return fmt.Errorf("no topic configured")
	}
	if c.PublishInterval <= 0 {
		return fmt.Errorf("publish interval must be greater than 0")
	}
	return nil
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func splitList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
