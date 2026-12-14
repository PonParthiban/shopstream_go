package notifier

import (
	"context"
	"sync"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DedupRepository tracks processed event IDs to guarantee idempotent consumption.
type DedupRepository interface {
	// InsertIfNew attempts to record eventID as processed.
	// It returns (true, nil) if this call recorded eventID for the first time,
	// or (false, nil) if eventID was already recorded.
	InsertIfNew(ctx context.Context, eventID uuid.UUID) (bool, error)
}

// InMemoryDedupRepository is a goroutine-safe in-memory implementation of DedupRepository for unit tests.
type InMemoryDedupRepository struct {
	mu     sync.Mutex
	events map[uuid.UUID]time.Time
}

// NewInMemoryDedupRepository creates an in-memory dedup repository.
func NewInMemoryDedupRepository() *InMemoryDedupRepository {
	return &InMemoryDedupRepository{
		events: make(map[uuid.UUID]time.Time),
	}
}

func (r *InMemoryDedupRepository) InsertIfNew(ctx context.Context, eventID uuid.UUID) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.events[eventID]; exists {
		return false, nil
	}
	r.events[eventID] = time.Now().UTC()
	return true, nil
}

// PostgresDedupRepository records processed event IDs in PostgreSQL.
// It participates in any active transaction attached to ctx via repository.QuerierFromContext.
type PostgresDedupRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresDedupRepository creates a PostgreSQL-backed DedupRepository.
func NewPostgresDedupRepository(pool *pgxpool.Pool) *PostgresDedupRepository {
	return &PostgresDedupRepository{pool: pool}
}

func (r *PostgresDedupRepository) InsertIfNew(ctx context.Context, eventID uuid.UUID) (bool, error) {
	// ON CONFLICT DO NOTHING avoids aborting the surrounding PostgreSQL transaction on duplicate delivery.
	const query = `
		INSERT INTO processed_events (event_id, processed_at)
		VALUES ($1, $2)
		ON CONFLICT (event_id) DO NOTHING`

	q := repository.QuerierFromContext(ctx, r.pool)
	tag, err := q.Exec(ctx, query, eventID, time.Now().UTC())
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}
