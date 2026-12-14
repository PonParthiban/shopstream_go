package models

import (
	"time"

	"github.com/google/uuid"
)

const (
	NotificationChannelEmail = "email"
	NotificationStatusSent   = "sent"
	NotificationStatusFailed = "failed"
)

// Notification represents a persisted customer notification for an order event.
type Notification struct {
	ID      uuid.UUID `json:"id"`
	OrderID uuid.UUID `json:"order_id"`
	UserID  uuid.UUID `json:"user_id"`
	Channel string    `json:"channel"`
	Status  string    `json:"status"`
	Message string    `json:"message"`
	SentAt  time.Time `json:"sent_at"`
}

// ProcessedEvent tracks consumed event IDs to guarantee idempotent processing.
type ProcessedEvent struct {
	EventID     uuid.UUID `json:"event_id"`
	ProcessedAt time.Time `json:"processed_at"`
}
