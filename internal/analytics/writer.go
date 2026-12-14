package analytics

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// BatchWriter abstracts ClickHouse batch insertion for decoupling and unit testing.
type BatchWriter interface {
	WriteBatch(ctx context.Context, rows []OrderItemEventRow) error
	Ping(ctx context.Context) error
	EnsureSchema(ctx context.Context) error
	Close() error
}

// ClickHouseWriter writes analytics event batches to ClickHouse over the native TCP protocol (port 19000).
type ClickHouseWriter struct {
	conn     driver.Conn
	database string
}

// NewClickHouseWriter opens a native-protocol ClickHouse connection using clickhouse-go/v2.
func NewClickHouseWriter(addr, database, username, password string) (*ClickHouseWriter, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: database,
			Username: username,
			Password: password,
		},
		DialTimeout:     5 * time.Second,
		ConnMaxLifetime: 10 * time.Minute,
	})
	if err != nil {
		return nil, fmt.Errorf("open clickhouse connection: %w", err)
	}
	return &ClickHouseWriter{conn: conn, database: database}, nil
}

// Ping verifies ClickHouse connectivity at startup.
func (w *ClickHouseWriter) Ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := w.conn.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping clickhouse: %w", err)
	}
	return nil
}

// EnsureSchema creates the shopstream_analytics database and order_item_events table if missing.
func (w *ClickHouseWriter) EnsureSchema(ctx context.Context) error {
	schemaCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := EnsureSchema(schemaCtx, w.conn.Exec); err != nil {
		return fmt.Errorf("ensure clickhouse schema: %w", err)
	}
	return nil
}

// WriteBatch inserts a slice of OrderItemEventRow in a single native ClickHouse batch.
// If any append or Send step fails, the whole batch is treated as failed so Kafka offsets are not committed.
func (w *ClickHouseWriter) WriteBatch(ctx context.Context, rows []OrderItemEventRow) error {
	if len(rows) == 0 {
		return nil
	}

	const insertSQL = `INSERT INTO shopstream_analytics.order_item_events (
		event_id,
		event_type,
		order_id,
		user_id,
		product_id,
		quantity,
		unit_price_cents,
		line_total_cents,
		order_total_cents,
		status,
		previous_status,
		created_at,
		event_time
	)`

	batch, err := w.conn.PrepareBatch(ctx, insertSQL)
	if err != nil {
		return fmt.Errorf("prepare clickhouse batch: %w", err)
	}

	for _, r := range rows {
		if err := batch.Append(
			r.EventID,
			r.EventType,
			r.OrderID,
			r.UserID,
			r.ProductID,
			r.Quantity,
			r.UnitPriceCents,
			r.LineTotalCents,
			r.OrderTotalCents,
			r.Status,
			r.PreviousStatus,
			r.CreatedAt.UTC(),
			r.EventTime.UTC(),
		); err != nil {
			_ = batch.Abort()
			return fmt.Errorf("append row to clickhouse batch: %w", err)
		}
	}

	if err := batch.Send(); err != nil {
		return fmt.Errorf("send clickhouse batch: %w", err)
	}
	return nil
}

// Conn returns the underlying ClickHouse driver connection (useful for analytics queries in tests).
func (w *ClickHouseWriter) Conn() driver.Conn {
	return w.conn
}

// Close closes the ClickHouse connection.
func (w *ClickHouseWriter) Close() error {
	return w.conn.Close()
}
