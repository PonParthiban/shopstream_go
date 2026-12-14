package repository

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInMemoryProductRepository_CRUDAndPagination(t *testing.T) {
	repo := NewInMemoryProductRepository()
	ctx := context.Background()

	emptyList, err := repo.List(ctx, 10, 0)
	require.NoError(t, err)
	assert.NotNil(t, emptyList)
	assert.Empty(t, emptyList)

	now := time.Now().UTC()
	createdIDs := make([]uuid.UUID, 0, 5)
	for i := 0; i < 5; i++ {
		p := &models.Product{
			ID:          uuid.New(),
			Name:        fmt.Sprintf("Product %d", i),
			Description: "Desc",
			PriceCents:  int64(1000 + i*100),
			Stock:       10 + i,
			Category:    "Electronics",
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		require.NoError(t, repo.Create(ctx, p))
		createdIDs = append(createdIDs, p.ID)
	}

	// Verify immutability when caller mutates returned copy
	fetched, err := repo.GetByID(ctx, createdIDs[0])
	require.NoError(t, err)
	fetched.Name = "Mutated"
	fetchedAgain, err := repo.GetByID(ctx, createdIDs[0])
	require.NoError(t, err)
	assert.Equal(t, "Product 0", fetchedAgain.Name)

	// Deterministic pagination
	page1, err := repo.List(ctx, 2, 0)
	require.NoError(t, err)
	require.Len(t, page1, 2)
	assert.Equal(t, createdIDs[0], page1[0].ID)
	assert.Equal(t, createdIDs[1], page1[1].ID)

	page2, err := repo.List(ctx, 2, 2)
	require.NoError(t, err)
	require.Len(t, page2, 2)
	assert.Equal(t, createdIDs[2], page2[0].ID)
	assert.Equal(t, createdIDs[3], page2[1].ID)

	outOfRange, err := repo.List(ctx, 2, 10)
	require.NoError(t, err)
	assert.NotNil(t, outOfRange)
	assert.Empty(t, outOfRange)

	// Update
	fetchedAgain.Name = "Updated Product 0"
	fetchedAgain.PriceCents = 2500
	require.NoError(t, repo.Update(ctx, fetchedAgain))

	afterUpdate, err := repo.GetByID(ctx, createdIDs[0])
	require.NoError(t, err)
	assert.Equal(t, "Updated Product 0", afterUpdate.Name)
	assert.Equal(t, int64(2500), afterUpdate.PriceCents)

	// Delete
	require.NoError(t, repo.Delete(ctx, createdIDs[0]))
	_, err = repo.GetByID(ctx, createdIDs[0])
	assert.ErrorIs(t, err, ErrNotFound)

	assert.ErrorIs(t, repo.Delete(ctx, createdIDs[0]), ErrNotFound)
	assert.ErrorIs(t, repo.Update(ctx, fetchedAgain), ErrNotFound)
}

func TestInMemoryProductRepository_ConcurrentAccess(t *testing.T) {
	repo := NewInMemoryProductRepository()
	ctx := context.Background()
	now := time.Now().UTC()

	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := &models.Product{
				ID:         uuid.New(),
				Name:       fmt.Sprintf("Item-%d", idx),
				PriceCents: 500,
				Stock:      5,
				Category:   "Books",
				CreatedAt:  now,
				UpdatedAt:  now,
			}
			_ = repo.Create(ctx, p)
			_, _ = repo.GetByID(ctx, p.ID)
			_, _ = repo.List(ctx, 10, 0)
			p.Stock = 3
			_ = repo.Update(ctx, p)
		}(i)
	}
	wg.Wait()

	all, err := repo.List(ctx, 100, 0)
	require.NoError(t, err)
	assert.Len(t, all, 30)
}
