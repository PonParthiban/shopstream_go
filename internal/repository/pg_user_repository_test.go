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

func TestPostgresUserRepository_Integration(t *testing.T) {
	pool := setupTestPostgresPool(t)
	repo := NewPostgresUserRepository(pool)
	ctx := context.Background()

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Alice",
		Email:        "  Alice@Example.COM ",
		PasswordHash: "$2a$10$dummyhashvalue",
		CreatedAt:    time.Now().UTC().Truncate(time.Microsecond),
	}
	require.NoError(t, repo.Create(ctx, user))
	assert.Equal(t, "alice@example.com", user.Email)

	// Case-insensitive duplicate email returns ErrConflict
	dup := &models.User{
		ID:           uuid.New(),
		Name:         "Alice Clone",
		Email:        "alice@example.com",
		PasswordHash: "$2a$10$otherhash",
		CreatedAt:    time.Now().UTC(),
	}
	err := repo.Create(ctx, dup)
	assert.ErrorIs(t, err, ErrConflict)

	byEmail, err := repo.GetByEmail(ctx, "ALICE@EXAMPLE.COM")
	require.NoError(t, err)
	assert.Equal(t, user.ID, byEmail.ID)
	assert.Equal(t, "alice@example.com", byEmail.Email)

	byID, err := repo.GetByID(ctx, user.ID)
	require.NoError(t, err)
	assert.Equal(t, "Alice", byID.Name)

	_, err = repo.GetByID(ctx, uuid.New())
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = repo.GetByEmail(ctx, "nobody@example.com")
	assert.ErrorIs(t, err, ErrNotFound)
}
