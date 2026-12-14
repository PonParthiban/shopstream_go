package repository

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
)

// ProductRepository defines persistence operations for products.
// All methods accept context.Context as the first parameter for PostgreSQL compatibility.
type ProductRepository interface {
	Create(ctx context.Context, product *models.Product) error
	GetByID(ctx context.Context, id uuid.UUID) (*models.Product, error)
	List(ctx context.Context, limit, offset int) ([]models.Product, error)
	Update(ctx context.Context, product *models.Product) error
	Delete(ctx context.Context, id uuid.UUID) error
	// DeductStockBatch atomically verifies all products exist with sufficient stock
	// and deducts their quantities, returning price snapshots per product ID.
	DeductStockBatch(ctx context.Context, items []models.OrderItemRequest) (map[uuid.UUID]models.Product, error)
	// RestoreStockBatch compensates a previous DeductStockBatch if downstream persistence fails.
	RestoreStockBatch(ctx context.Context, items []models.OrderItemRequest) error
	// SetStock atomically sets the absolute stock level for a product.
	SetStock(ctx context.Context, id uuid.UUID, quantity int) (*models.Product, error)
}

// InMemoryProductRepository is a goroutine-safe in-memory implementation of ProductRepository.
type InMemoryProductRepository struct {
	mu       sync.RWMutex
	products map[uuid.UUID]models.Product
	order    []uuid.UUID
}

// NewInMemoryProductRepository creates a ready-to-use in-memory product repository.
func NewInMemoryProductRepository() *InMemoryProductRepository {
	return &InMemoryProductRepository{
		products: make(map[uuid.UUID]models.Product),
		order:    make([]uuid.UUID, 0),
	}
}

func (r *InMemoryProductRepository) Create(ctx context.Context, product *models.Product) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.products[product.ID]; exists {
		return ErrConflict
	}

	r.products[product.ID] = *product
	r.order = append(r.order, product.ID)
	return nil
}

func (r *InMemoryProductRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Product, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	p, ok := r.products[id]
	if !ok {
		return nil, ErrNotFound
	}
	copyProduct := p
	return &copyProduct, nil
}

func (r *InMemoryProductRepository) List(ctx context.Context, limit, offset int) ([]models.Product, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if offset < 0 {
		offset = 0
	}
	if limit <= 0 || offset >= len(r.order) {
		return []models.Product{}, nil
	}

	end := offset + limit
	if end > len(r.order) {
		end = len(r.order)
	}

	result := make([]models.Product, 0, end-offset)
	for _, id := range r.order[offset:end] {
		if p, ok := r.products[id]; ok {
			result = append(result, p)
		}
	}
	return result, nil
}

func (r *InMemoryProductRepository) Update(ctx context.Context, product *models.Product) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	existing, ok := r.products[product.ID]
	if !ok {
		return ErrNotFound
	}

	updated := *product
	if updated.CreatedAt.IsZero() {
		updated.CreatedAt = existing.CreatedAt
	}
	r.products[product.ID] = updated
	return nil
}

func (r *InMemoryProductRepository) Delete(ctx context.Context, id uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.products[id]; !ok {
		return ErrNotFound
	}

	delete(r.products, id)
	for i, existingID := range r.order {
		if existingID == id {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	return nil
}

func (r *InMemoryProductRepository) DeductStockBatch(ctx context.Context, items []models.OrderItemRequest) (map[uuid.UUID]models.Product, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	snapshots := make(map[uuid.UUID]models.Product, len(items))
	for _, item := range items {
		p, ok := r.products[item.ProductID]
		if !ok {
			return nil, fmt.Errorf("%w: product %s", ErrNotFound, item.ProductID)
		}
		if p.Stock < item.Quantity {
			return nil, fmt.Errorf("%w: product %s has %d in stock, requested %d", ErrInsufficientStock, item.ProductID, p.Stock, item.Quantity)
		}
		snapshots[item.ProductID] = p
	}

	now := time.Now().UTC()
	for _, item := range items {
		p := r.products[item.ProductID]
		p.Stock -= item.Quantity
		p.UpdatedAt = now
		r.products[item.ProductID] = p
	}

	return snapshots, nil
}

func (r *InMemoryProductRepository) RestoreStockBatch(ctx context.Context, items []models.OrderItemRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now().UTC()
	for _, item := range items {
		p, ok := r.products[item.ProductID]
		if !ok {
			continue
		}
		p.Stock += item.Quantity
		p.UpdatedAt = now
		r.products[item.ProductID] = p
	}
	return nil
}

func (r *InMemoryProductRepository) SetStock(ctx context.Context, id uuid.UUID, quantity int) (*models.Product, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	p, ok := r.products[id]
	if !ok {
		return nil, ErrNotFound
	}

	p.Stock = quantity
	p.UpdatedAt = time.Now().UTC()
	r.products[id] = p

	copyProduct := p
	return &copyProduct, nil
}
