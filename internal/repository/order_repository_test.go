package repository

import (
	"context"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInMemoryOrderRepository_OwnershipAndPagination(t *testing.T) {
	repo := NewInMemoryOrderRepository()
	ctx := context.Background()

	userA := uuid.New()
	userB := uuid.New()
	productID := uuid.New()

	order1 := &models.Order{
		ID:     uuid.New(),
		UserID: userA,
		Items: []models.OrderItem{
			{ProductID: productID, Quantity: 2, UnitPriceCents: 1500},
		},
		TotalAmountCents: 3000,
		Status:           models.OrderStatusPending,
		CreatedAt:        time.Now().UTC(),
	}
	order2 := &models.Order{
		ID:     uuid.New(),
		UserID: userA,
		Items: []models.OrderItem{
			{ProductID: productID, Quantity: 1, UnitPriceCents: 1500},
		},
		TotalAmountCents: 1500,
		Status:           models.OrderStatusPending,
		CreatedAt:        time.Now().UTC(),
	}
	orderB := &models.Order{
		ID:               uuid.New(),
		UserID:           userB,
		Items:            []models.OrderItem{{ProductID: productID, Quantity: 1, UnitPriceCents: 1500}},
		TotalAmountCents: 1500,
		Status:           models.OrderStatusPending,
		CreatedAt:        time.Now().UTC(),
	}

	require.NoError(t, repo.Create(ctx, order1))
	require.NoError(t, repo.Create(ctx, order2))
	require.NoError(t, repo.Create(ctx, orderB))

	// User A sees own order, User B gets ErrNotFound
	fetched, err := repo.GetByIDAndUser(ctx, order1.ID, userA)
	require.NoError(t, err)
	assert.Equal(t, order1.ID, fetched.ID)

	_, err = repo.GetByIDAndUser(ctx, order1.ID, userB)
	assert.ErrorIs(t, err, ErrNotFound)

	// Defensive copy on Items slice
	fetched.Items[0].Quantity = 999
	refetched, err := repo.GetByIDAndUser(ctx, order1.ID, userA)
	require.NoError(t, err)
	assert.Equal(t, 2, refetched.Items[0].Quantity)

	// Pagination scoped to userA
	page, err := repo.ListByUser(ctx, userA, 1, 1)
	require.NoError(t, err)
	require.Len(t, page, 1)
	assert.Equal(t, order2.ID, page[0].ID)

	empty, err := repo.ListByUser(ctx, uuid.New(), 10, 0)
	require.NoError(t, err)
	assert.NotNil(t, empty)
	assert.Empty(t, empty)
}
