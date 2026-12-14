package analytics

import (
	"context"
	"time"

	"github.com/google/uuid"
)

const createDatabaseSQL = `CREATE DATABASE IF NOT EXISTS shopstream_analytics`

const createOrderItemEventsTableSQL = `
CREATE TABLE IF NOT EXISTS shopstream_analytics.order_item_events
(
    event_id          UUID,
    event_type        LowCardinality(String),
    order_id          UUID,
    user_id           UUID,
    product_id        UUID,
    quantity          UInt32,
    unit_price_cents  Int64,
    line_total_cents  Int64,
    order_total_cents Int64,
    status            LowCardinality(String),
    previous_status   LowCardinality(String),
    created_at        DateTime64(3, 'UTC'),
    event_time        DateTime64(3, 'UTC'),
    ingested_at       DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(created_at)
ORDER BY (created_at, order_id, event_type, product_id)`

// OrderItemEventRow represents one denormalized analytics row per order item per lifecycle event.
type OrderItemEventRow struct {
	EventID         uuid.UUID
	EventType       string
	OrderID         uuid.UUID
	UserID          uuid.UUID
	ProductID       uuid.UUID
	Quantity        uint32
	UnitPriceCents  int64
	LineTotalCents  int64
	OrderTotalCents int64
	Status          string
	PreviousStatus  string
	CreatedAt       time.Time
	EventTime       time.Time
}

// EnsureSchema executes idempotent ClickHouse DDL statements using execFn.
func EnsureSchema(ctx context.Context, execFn func(ctx context.Context, query string, args ...any) error) error {
	if err := execFn(ctx, createDatabaseSQL); err != nil {
		return err
	}
	return execFn(ctx, createOrderItemEventsTableSQL)
}
