package repository

import (
	"context"
	"sync"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
)

// OrderRepository defines persistence operations for customer orders.
// All methods accept context.Context as the first parameter for PostgreSQL compatibility.
type OrderRepository interface {
	Create(ctx context.Context, order *models.Order) error
	GetByIDAndUser(ctx context.Context, id, userID uuid.UUID) (*models.Order, error)
	GetByIDAndUserForUpdate(ctx context.Context, id, userID uuid.UUID) (*models.Order, error)
	UpdateStatus(ctx context.Context, id, userID uuid.UUID, expectedFrom, newStatus models.OrderStatus) error
	ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Order, error)
}

// InMemoryOrderRepository is a goroutine-safe in-memory implementation of OrderRepository.
type InMemoryOrderRepository struct {
	mu     sync.RWMutex
	orders map[uuid.UUID]models.Order
	byUser map[uuid.UUID][]uuid.UUID
}

// NewInMemoryOrderRepository creates a ready-to-use in-memory order repository.
func NewInMemoryOrderRepository() *InMemoryOrderRepository {
	return &InMemoryOrderRepository{
		orders: make(map[uuid.UUID]models.Order),
		byUser: make(map[uuid.UUID][]uuid.UUID),
	}
}

func (r *InMemoryOrderRepository) Create(ctx context.Context, order *models.Order) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.orders[order.ID]; exists {
		return ErrConflict
	}

	stored := cloneOrder(order)
	r.orders[stored.ID] = stored
	r.byUser[stored.UserID] = append(r.byUser[stored.UserID], stored.ID)
	return nil
}

func (r *InMemoryOrderRepository) GetByIDAndUser(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	order, ok := r.orders[id]
	if !ok || order.UserID != userID {
		return nil, ErrNotFound
	}
	copyOrder := cloneOrder(&order)
	return &copyOrder, nil
}

func (r *InMemoryOrderRepository) GetByIDAndUserForUpdate(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	return r.GetByIDAndUser(ctx, id, userID)
}

func (r *InMemoryOrderRepository) UpdateStatus(ctx context.Context, id, userID uuid.UUID, expectedFrom, newStatus models.OrderStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	order, ok := r.orders[id]
	if !ok || order.UserID != userID {
		return ErrNotFound
	}
	if order.Status != expectedFrom {
		return ErrConflict
	}
	order.Status = newStatus
	r.orders[id] = order
	return nil
}

func (r *InMemoryOrderRepository) ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Order, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	ids := r.byUser[userID]
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 || offset >= len(ids) {
		return []models.Order{}, nil
	}

	end := offset + limit
	if end > len(ids) {
		end = len(ids)
	}

	result := make([]models.Order, 0, end-offset)
	for _, id := range ids[offset:end] {
		if o, ok := r.orders[id]; ok {
			result = append(result, cloneOrder(&o))
		}
	}
	return result, nil
}

func cloneOrder(o *models.Order) models.Order {
	cloned := *o
	if o.Items != nil {
		cloned.Items = make([]models.OrderItem, len(o.Items))
		copy(cloned.Items, o.Items)
	}
	return cloned
}
