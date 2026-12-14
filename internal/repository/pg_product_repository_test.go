package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPostgresProductRepository_Integration(t *testing.T) {
	pool := setupTestPostgresPool(t)
	repo := NewPostgresProductRepository(pool)
	ctx := context.Background()

	// Empty list returns non-nil empty slice
	empty, err := repo.List(ctx, 10, 0)
	require.NoError(t, err)
	assert.NotNil(t, empty)
	assert.Empty(t, empty)

	baseTime := time.Now().UTC().Truncate(time.Microsecond)
	created := make([]*models.Product, 0, 3)
	for i := 0; i < 3; i++ {
		p := &models.Product{
			ID:          uuid.New(),
			Name:        fmt.Sprintf("PG Product %d", i),
			Description: "Postgres item",
			PriceCents:  int64(1500 + i*500),
			Stock:       10 + i,
			Category:    "Hardware",
			CreatedAt:   baseTime.Add(time.Duration(i) * time.Millisecond),
			UpdatedAt:   baseTime.Add(time.Duration(i) * time.Millisecond),
		}
		require.NoError(t, repo.Create(ctx, p))
		created = append(created, p)
	}

	// Duplicate ID maps to ErrConflict
	err = repo.Create(ctx, created[0])
	assert.ErrorIs(t, err, ErrConflict)

	// GetByID
	fetched, err := repo.GetByID(ctx, created[1].ID)
	require.NoError(t, err)
	assert.Equal(t, "PG Product 1", fetched.Name)
	assert.Equal(t, int64(2000), fetched.PriceCents)

	// List pagination ordered by created_at, id
	page, err := repo.List(ctx, 2, 1)
	require.NoError(t, err)
	require.Len(t, page, 2)
	assert.Equal(t, created[1].ID, page[0].ID)
	assert.Equal(t, created[2].ID, page[1].ID)

	// Update
	fetched.Name = "PG Product 1 Updated"
	fetched.PriceCents = 2999
	fetched.Stock = 4
	require.NoError(t, repo.Update(ctx, fetched))

	afterUpdate, err := repo.GetByID(ctx, created[1].ID)
	require.NoError(t, err)
	assert.Equal(t, "PG Product 1 Updated", afterUpdate.Name)
	assert.Equal(t, int64(2999), afterUpdate.PriceCents)
	assert.Equal(t, 4, afterUpdate.Stock)

	// SetStock
	stockUpdated, err := repo.SetStock(ctx, created[1].ID, 0)
	require.NoError(t, err)
	assert.Equal(t, 0, stockUpdated.Stock)

	// Delete + 404 checks
	require.NoError(t, repo.Delete(ctx, created[0].ID))
	_, err = repo.GetByID(ctx, created[0].ID)
	assert.ErrorIs(t, err, ErrNotFound)
	assert.ErrorIs(t, repo.Delete(ctx, created[0].ID), ErrNotFound)
	assert.ErrorIs(t, repo.Update(ctx, created[0]), ErrNotFound)
	_, err = repo.SetStock(ctx, uuid.New(), 5)
	assert.ErrorIs(t, err, ErrNotFound)
}
