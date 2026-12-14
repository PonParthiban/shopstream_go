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

func TestInMemoryUserRepository_CRUDAndEmailNormalization(t *testing.T) {
	repo := NewInMemoryUserRepository()
	ctx := context.Background()

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Alice",
		Email:        "  Alice@Example.COM ",
		PasswordHash: "hashed",
		CreatedAt:    time.Now().UTC(),
	}
	require.NoError(t, repo.Create(ctx, user))

	// Duplicate normalized email rejected
	dup := &models.User{
		ID:           uuid.New(),
		Name:         "Alice 2",
		Email:        "alice@example.com",
		PasswordHash: "hashed2",
		CreatedAt:    time.Now().UTC(),
	}
	assert.ErrorIs(t, repo.Create(ctx, dup), ErrConflict)

	byEmail, err := repo.GetByEmail(ctx, "ALICE@example.com")
	require.NoError(t, err)
	assert.Equal(t, user.ID, byEmail.ID)
	assert.Equal(t, "alice@example.com", byEmail.Email)

	byID, err := repo.GetByID(ctx, user.ID)
	require.NoError(t, err)
	assert.Equal(t, "Alice", byID.Name)

	// Defensive copy check
	byID.Name = "Mutated"
	refetched, err := repo.GetByID(ctx, user.ID)
	require.NoError(t, err)
	assert.Equal(t, "Alice", refetched.Name)

	_, err = repo.GetByID(ctx, uuid.New())
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = repo.GetByEmail(ctx, "nobody@example.com")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestInMemoryUserRepository_ConcurrentCreate(t *testing.T) {
	repo := NewInMemoryUserRepository()
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			u := &models.User{
				ID:           uuid.New(),
				Name:         fmt.Sprintf("User %d", idx),
				Email:        fmt.Sprintf("user%d@example.com", idx),
				PasswordHash: "hash",
				CreatedAt:    time.Now().UTC(),
			}
			_ = repo.Create(ctx, u)
			_, _ = repo.GetByID(ctx, u.ID)
			_, _ = repo.GetByEmail(ctx, u.Email)
		}(i)
	}
	wg.Wait()
}
