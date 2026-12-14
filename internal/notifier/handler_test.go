package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLogNotifier_LogsConfirmation(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	n := NewLogNotifier(logger)

	order := models.Order{
		ID:               uuid.New(),
		UserID:           uuid.New(),
		TotalAmountCents: 14999,
	}
	require.NoError(t, n.Notify(context.Background(), order))

	logged := buf.String()
	assert.Contains(t, logged, "order confirmation sent to user "+order.UserID.String())
	assert.Contains(t, logged, order.ID.String())
	assert.Contains(t, logged, "14999")
}

func TestOrderCreatedHandler_DeduplicatesAndValidates(t *testing.T) {
	ctx := context.Background()
	dedupRepo := NewInMemoryDedupRepository()
	notifRepo := repository.NewInMemoryNotificationRepository()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	handler := NewOrderCreatedHandler(dedupRepo, notifRepo, nil, NewLogNotifier(logger), logger)

	order := models.Order{
		ID:               uuid.New(),
		UserID:           uuid.New(),
		Items:            []models.OrderItem{{ProductID: uuid.New(), Quantity: 1, UnitPriceCents: 5000}},
		TotalAmountCents: 5000,
		Status:           models.OrderStatusPending,
		CreatedAt:        time.Now().UTC(),
	}
	payload, err := json.Marshal(order)
	require.NoError(t, err)

	eventID := uuid.New()
	headers := map[string]string{"event_id": eventID.String()}

	// First delivery persists 1 notification
	require.NoError(t, handler.Handle(ctx, headers, payload))
	list, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, order.ID, list[0].OrderID)
	assert.Equal(t, models.NotificationStatusSent, list[0].Status)
	assert.Equal(t, models.NotificationChannelEmail, list[0].Channel)

	// Duplicate delivery is skipped without adding a second notification
	require.NoError(t, handler.Handle(ctx, headers, payload))
	listAfterDup, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
	require.NoError(t, err)
	require.Len(t, listAfterDup, 1)
	assert.Contains(t, buf.String(), "duplicate event skipped")

	// Permanent errors on invalid header or malformed payload
	errMissingHeader := handler.Handle(ctx, map[string]string{}, payload)
	assert.True(t, errors.Is(errMissingHeader, ErrPermanent))

	errBadPayload := handler.Handle(ctx, map[string]string{"event_id": uuid.NewString()}, []byte("{not-json"))
	assert.True(t, errors.Is(errBadPayload, ErrPermanent))
}
