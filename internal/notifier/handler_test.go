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

func TestLogNotifier_LogsAllEventTypes(t *testing.T) {
	order := models.Order{
		ID:               uuid.New(),
		UserID:           uuid.New(),
		TotalAmountCents: 14999,
	}

	cases := []struct {
		eventType string
		wantSub   string
	}{
		{models.OutboxEventOrderCreated, "order confirmation sent to user " + order.UserID.String()},
		{models.OutboxEventOrderPaid, "payment received for order " + order.ID.String()},
		{models.OutboxEventOrderShipped, "your order " + order.ID.String() + " has shipped"},
		{models.OutboxEventOrderCancelled, "your order " + order.ID.String() + " has been cancelled"},
	}

	for _, tc := range cases {
		t.Run(tc.eventType, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			n := NewLogNotifier(logger)

			require.NoError(t, n.Notify(context.Background(), tc.eventType, order))
			assert.Contains(t, buf.String(), tc.wantSub)
		})
	}
}

func TestOrderEventHandler_BranchesDeduplicatesAndValidates(t *testing.T) {
	ctx := context.Background()
	dedupRepo := NewInMemoryDedupRepository()
	notifRepo := repository.NewInMemoryNotificationRepository()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	handler := NewOrderEventHandler(dedupRepo, notifRepo, nil, NewLogNotifier(logger), logger)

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

	createdEventID := uuid.New()
	createdHeaders := map[string]string{
		"event_id":   createdEventID.String(),
		"event_type": models.OutboxEventOrderCreated,
	}

	// First delivery persists OrderCreated notification
	require.NoError(t, handler.Handle(ctx, createdHeaders, payload))
	list, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Contains(t, list[0].Message, "order confirmation sent")

	// Duplicate delivery of same event_id is skipped
	require.NoError(t, handler.Handle(ctx, createdHeaders, payload))
	listAfterDup, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
	require.NoError(t, err)
	require.Len(t, listAfterDup, 1)
	assert.Contains(t, buf.String(), "duplicate event skipped")

	// Subsequent lifecycle events with distinct event_ids produce distinct notifications
	paidOrder := order
	paidOrder.Status = models.OrderStatusPaid
	paidPayload, err := json.Marshal(paidOrder)
	require.NoError(t, err)
	require.NoError(t, handler.Handle(ctx, map[string]string{
		"event_id":   uuid.NewString(),
		"event_type": models.OutboxEventOrderPaid,
	}, paidPayload))

	shippedOrder := order
	shippedOrder.Status = models.OrderStatusShipped
	shippedPayload, err := json.Marshal(shippedOrder)
	require.NoError(t, err)
	require.NoError(t, handler.Handle(ctx, map[string]string{
		"event_id":   uuid.NewString(),
		"event_type": models.OutboxEventOrderShipped,
	}, shippedPayload))

	allNotifs, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
	require.NoError(t, err)
	require.Len(t, allNotifs, 3)

	// Permanent errors on invalid header, unsupported event_type, or malformed payload
	assert.True(t, errors.Is(handler.Handle(ctx, map[string]string{}, payload), ErrPermanent))
	assert.True(t, errors.Is(handler.Handle(ctx, map[string]string{"event_id": uuid.NewString(), "event_type": "UnknownEvent"}, payload), ErrPermanent))
	assert.True(t, errors.Is(handler.Handle(ctx, map[string]string{"event_id": uuid.NewString()}, []byte("{not-json")), ErrPermanent))
}
