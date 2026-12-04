package app

import (
	"time"
)

// Event is the payload published by the producer and consumed by the consumer.
type Event struct {
	// Seq is a monotonically increasing counter per producer instance.
	Seq int64 `json:"seq"`
	// Timestamp is the moment the message was created.
	Timestamp time.Time `json:"timestamp"`
	// Producer identifies the producer instance.
	Producer string `json:"producer"`
	// Message is the human readable payload.
	Message string `json:"message"`
}
