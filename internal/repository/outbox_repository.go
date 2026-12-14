package repository

import (
	"context"
	"sync"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
)

// OutboxRepository defines persistence operations for the transactional outbox table.
type OutboxRepository interface {
	Insert(ctx context.Context, event *models.OutboxEvent) error
	ListUnpublished(ctx context.Context, limit int) ([]models.OutboxEvent, error)
	MarkPublished(ctx context.Context, id uuid.UUID, publishedAt time.Time) error
}

// InMemoryOutboxRepository is a goroutine-safe in-memory implementation of OutboxRepository for unit tests.
type InMemoryOutboxRepository struct {
	mu     sync.RWMutex
	events map[uuid.UUID]models.OutboxEvent
	order  []uuid.UUID
}

// NewInMemoryOutboxRepository creates an in-memory outbox repository.
func NewInMemoryOutboxRepository() *InMemoryOutboxRepository {
	return &InMemoryOutboxRepository{
		events: make(map[uuid.UUID]models.OutboxEvent),
		order:  make([]uuid.UUID, 0),
	}
}

func (r *InMemoryOutboxRepository) Insert(ctx context.Context, event *models.OutboxEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.events[event.ID]; exists {
		return ErrConflict
	}

	r.events[event.ID] = cloneOutboxEvent(event)
	r.order = append(r.order, event.ID)
	return nil
}

func (r *InMemoryOutboxRepository) ListUnpublished(ctx context.Context, limit int) ([]models.OutboxEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if limit <= 0 {
		return []models.OutboxEvent{}, nil
	}

	result := make([]models.OutboxEvent, 0)
	for _, id := range r.order {
		ev, ok := r.events[id]
		if !ok || ev.PublishedAt != nil {
			continue
		}
		result = append(result, cloneOutboxEvent(&ev))
		if len(result) >= limit {
			break
		}
	}
	return result, nil
}

func (r *InMemoryOutboxRepository) MarkPublished(ctx context.Context, id uuid.UUID, publishedAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	ev, ok := r.events[id]
	if !ok {
		return ErrNotFound
	}
	t := publishedAt.UTC()
	ev.PublishedAt = &t
	r.events[id] = ev
	return nil
}

func cloneOutboxEvent(ev *models.OutboxEvent) models.OutboxEvent {
	cloned := *ev
	if ev.Payload != nil {
		cloned.Payload = make([]byte, len(ev.Payload))
		copy(cloned.Payload, ev.Payload)
	}
	if ev.PublishedAt != nil {
		t := *ev.PublishedAt
		cloned.PublishedAt = &t
	}
	return cloned
}
