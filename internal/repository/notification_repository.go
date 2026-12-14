package repository

import (
	"context"
	"sort"
	"sync"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
)

// NotificationRepository defines persistence operations for customer notifications.
// The API service uses ListByUser (read-only), while the notifier service writes records via Create.
type NotificationRepository interface {
	Create(ctx context.Context, notification *models.Notification) error
	ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Notification, error)
}

// InMemoryNotificationRepository is a goroutine-safe in-memory implementation for unit tests.
type InMemoryNotificationRepository struct {
	mu            sync.RWMutex
	notifications map[uuid.UUID]models.Notification
	byUser        map[uuid.UUID][]uuid.UUID
}

// NewInMemoryNotificationRepository creates an in-memory notification repository.
func NewInMemoryNotificationRepository() *InMemoryNotificationRepository {
	return &InMemoryNotificationRepository{
		notifications: make(map[uuid.UUID]models.Notification),
		byUser:        make(map[uuid.UUID][]uuid.UUID),
	}
}

func (r *InMemoryNotificationRepository) Create(ctx context.Context, notification *models.Notification) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.notifications[notification.ID]; exists {
		return ErrConflict
	}

	stored := *notification
	r.notifications[stored.ID] = stored
	r.byUser[stored.UserID] = append(r.byUser[stored.UserID], stored.ID)
	return nil
}

func (r *InMemoryNotificationRepository) ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Notification, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	ids := r.byUser[userID]
	if len(ids) == 0 || limit <= 0 {
		return []models.Notification{}, nil
	}

	all := make([]models.Notification, 0, len(ids))
	for _, id := range ids {
		if n, ok := r.notifications[id]; ok {
			all = append(all, n)
		}
	}

	sort.Slice(all, func(i, j int) bool {
		if all[i].SentAt.Equal(all[j].SentAt) {
			return all[i].ID.String() > all[j].ID.String()
		}
		return all[i].SentAt.After(all[j].SentAt)
	})

	if offset < 0 {
		offset = 0
	}
	if offset >= len(all) {
		return []models.Notification{}, nil
	}

	end := offset + limit
	if end > len(all) {
		end = len(all)
	}
	result := make([]models.Notification, end-offset)
	copy(result, all[offset:end])
	return result, nil
}
