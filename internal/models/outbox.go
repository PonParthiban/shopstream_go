package models

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	OutboxAggregateOrder      = "order"
	OutboxEventOrderCreated   = "OrderCreated"
	OutboxEventOrderPaid      = "OrderPaid"
	OutboxEventOrderShipped   = "OrderShipped"
	OutboxEventOrderCancelled = "OrderCancelled"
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

// OrderLifecyclePayload wraps Order with an optional previous_status for transition events
// while preserving full JSON compatibility with OrderCreated consumers.
type OrderLifecyclePayload struct {
	Order
	PreviousStatus OrderStatus `json:"previous_status,omitempty"`
}
