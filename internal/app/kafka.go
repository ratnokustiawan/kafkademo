package app

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"

	"github.com/ThreeDotsLabs/watermill"
)

// newSaramaConfig returns the base sarama configuration used by both the
// publisher and the subscriber.
func newSaramaConfig(clientID string) *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.ClientID = clientID
	cfg.Metadata.Retry.Max = 10
	cfg.Metadata.Retry.Backoff = time.Second

	return cfg
}

// waitForBrokers blocks until the cluster answers on the bootstrap servers or
// the timeout expires. It makes the apps startable before/while the cluster
// is still booting.
func waitForBrokers(ctx context.Context, brokers []string, clientID string, timeout time.Duration, logger watermill.LoggerAdapter) error {
	deadline := time.Now().Add(timeout)

	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		client, err := sarama.NewClient(brokers, newSaramaConfig(clientID))
		if err == nil {
			_ = client.Close()
			logger.Info("kafka cluster is reachable", watermill.LogFields{"brokers": brokers})
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("kafka not reachable after %s: %w", timeout, err)
		}

		logger.Debug("kafka not reachable yet, retrying", watermill.LogFields{
			"brokers": brokers,
			"attempt": attempt,
			"err":     err.Error(),
		})

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}
