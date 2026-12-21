package model

import (
	"time"

	"github.com/google/uuid"
)

type OutboxEvent struct {
	ID            uuid.UUID
	AggregateType string
	AggregateID   uuid.UUID
	EventType     string
	Payload       []byte
	Headers       map[string]string
	Attempts      int
}

type OutboxStats struct {
	Pending int64
	Oldest  *time.Time
}
