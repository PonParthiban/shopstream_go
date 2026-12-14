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

func TestInMemoryNotificationRepository_CreateAndListByUser(t *testing.T) {
	repo := NewInMemoryNotificationRepository()
	ctx := context.Background()

	userA := uuid.New()
	userB := uuid.New()
	baseTime := time.Now().UTC()

	empty, err := repo.ListByUser(ctx, userA, 10, 0)
	require.NoError(t, err)
	assert.NotNil(t, empty)
	assert.Empty(t, empty)

	n1 := &models.Notification{
		ID:      uuid.New(),
		OrderID: uuid.New(),
		UserID:  userA,
		Channel: models.NotificationChannelEmail,
		Status:  models.NotificationStatusSent,
		Message: "Order 1 confirmed",
		SentAt:  baseTime,
	}
	n2 := &models.Notification{
		ID:      uuid.New(),
		OrderID: uuid.New(),
		UserID:  userA,
		Channel: models.NotificationChannelEmail,
		Status:  models.NotificationStatusSent,
		Message: "Order 2 confirmed",
		SentAt:  baseTime.Add(time.Second),
	}
	nB := &models.Notification{
		ID:      uuid.New(),
		OrderID: uuid.New(),
		UserID:  userB,
		Channel: models.NotificationChannelEmail,
		Status:  models.NotificationStatusSent,
		Message: "User B order",
		SentAt:  baseTime.Add(2 * time.Second),
	}

	require.NoError(t, repo.Create(ctx, n1))
	require.NoError(t, repo.Create(ctx, n2))
	require.NoError(t, repo.Create(ctx, nB))

	assert.ErrorIs(t, repo.Create(ctx, n1), ErrConflict)

	// Newest-first pagination scoped to userA
	page1, err := repo.ListByUser(ctx, userA, 1, 0)
	require.NoError(t, err)
	require.Len(t, page1, 1)
	assert.Equal(t, n2.ID, page1[0].ID)

	page2, err := repo.ListByUser(ctx, userA, 1, 1)
	require.NoError(t, err)
	require.Len(t, page2, 1)
	assert.Equal(t, n1.ID, page2[0].ID)

	outOfRange, err := repo.ListByUser(ctx, userA, 10, 5)
	require.NoError(t, err)
	assert.NotNil(t, outOfRange)
	assert.Empty(t, outOfRange)
}
