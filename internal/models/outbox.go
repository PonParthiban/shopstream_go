package models

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	OutboxAggregateOrder    = "order"
	OutboxEventOrderCreated = "OrderCreated"
)

// OutboxEvent represents a domain event persisted transactionally alongside business state.
type OutboxEvent struct {
	ID            uuid.UUID       `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	CreatedAt     time.Time       `json:"created_at"`
	PublishedAt   *time.Time      `json:"published_at,omitempty"`
}
