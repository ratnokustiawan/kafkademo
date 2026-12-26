package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/ThreeDotsLabs/watermill"

	"KafkaDemo/internal/app"
	"KafkaDemo/internal/config"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	logger := watermill.NewStdLogger(cfg.Debug, false)

	// SIGINT (ctrl+c) and SIGTERM stop the producer gracefully.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("starting kafka producer", watermill.LogFields{
		"brokers": cfg.Brokers,
		"topic":   cfg.Topic,
	})

	if err := app.NewProducer(cfg, logger).Run(ctx); err != nil {
		logger.Error("producer stopped with error", err, nil)
		os.Exit(1)
	}

	logger.Info("producer stopped", nil)
}
