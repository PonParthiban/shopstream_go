package repository

import (
	"context"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresOutboxRepository implements OutboxRepository backed by PostgreSQL via pgxpool.
type PostgresOutboxRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresOutboxRepository creates a PostgreSQL-backed OutboxRepository.
func NewPostgresOutboxRepository(pool *pgxpool.Pool) *PostgresOutboxRepository {
	return &PostgresOutboxRepository{pool: pool}
}

func (r *PostgresOutboxRepository) Insert(ctx context.Context, event *models.OutboxEvent) error {
	const query = `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)`

	q := querierFromContext(ctx, r.pool)
	_, err := q.Exec(
		ctx,
		query,
		event.ID,
		event.AggregateType,
		event.AggregateID,
		event.EventType,
		[]byte(event.Payload),
		event.CreatedAt,
		event.PublishedAt,
	)
	return mapPGError(err)
}

func (r *PostgresOutboxRepository) ListUnpublished(ctx context.Context, limit int) ([]models.OutboxEvent, error) {
	if limit <= 0 {
		return []models.OutboxEvent{}, nil
	}

	const query = `
		SELECT id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY created_at ASC, id ASC
		LIMIT $1`

	q := querierFromContext(ctx, r.pool)
	rows, err := q.Query(ctx, query, limit)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	events := make([]models.OutboxEvent, 0)
	for rows.Next() {
		var ev models.OutboxEvent
		var payloadBytes []byte
		if err := rows.Scan(
			&ev.ID,
			&ev.AggregateType,
			&ev.AggregateID,
			&ev.EventType,
			&payloadBytes,
			&ev.CreatedAt,
			&ev.PublishedAt,
		); err != nil {
			return nil, mapPGError(err)
		}
		ev.Payload = payloadBytes
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError(err)
	}
	return events, nil
}

func (r *PostgresOutboxRepository) MarkPublished(ctx context.Context, id uuid.UUID, publishedAt time.Time) error {
	const query = `
		UPDATE outbox_events
		SET published_at = $2
		WHERE id = $1`

	q := querierFromContext(ctx, r.pool)
	tag, err := q.Exec(ctx, query, id, publishedAt.UTC())
	if err != nil {
		return mapPGError(err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
