package services

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateOrderTransition_AllCombinations(t *testing.T) {
	allStatuses := []models.OrderStatus{
		models.OrderStatusPending,
		models.OrderStatusPaid,
		models.OrderStatusShipped,
		models.OrderStatusCancelled,
	}

	expected := map[transitionRule]string{
		{from: models.OrderStatusPending, to: models.OrderStatusPaid}:      models.OutboxEventOrderPaid,
		{from: models.OrderStatusPending, to: models.OrderStatusCancelled}: models.OutboxEventOrderCancelled,
		{from: models.OrderStatusPaid, to: models.OrderStatusShipped}:      models.OutboxEventOrderShipped,
		{from: models.OrderStatusPaid, to: models.OrderStatusCancelled}:    models.OutboxEventOrderCancelled,
	}

	for _, from := range allStatuses {
		for _, to := range allStatuses {
			name := string(from) + "_to_" + string(to)
			t.Run(name, func(t *testing.T) {
				wantEvent, allowed := expected[transitionRule{from: from, to: to}]
				gotEvent, err := ValidateOrderTransition(from, to)
				if allowed {
					require.NoError(t, err)
					assert.Equal(t, wantEvent, gotEvent)
				} else {
					require.ErrorIs(t, err, ErrConflict)
					assert.Empty(t, gotEvent)
				}
			})
		}
	}

	// Unknown status is rejected
	_, err := ValidateOrderTransition(models.OrderStatus("unknown"), models.OrderStatusPaid)
	require.ErrorIs(t, err, ErrConflict)
}

func TestOrderService_TransitionsAndOutboxRollback(t *testing.T) {
	ctx := context.Background()
	userID := uuid.New()
	otherUserID := uuid.New()

	setup := func(outbox repository.OutboxRepository) (OrderService, *models.Order) {
		productRepo := repository.NewInMemoryProductRepository()
		orderRepo := repository.NewInMemoryOrderRepository()
		productSvc := NewProductService(productRepo)
		orderSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(outbox))

		p, err := productSvc.Create(ctx, models.CreateProductRequest{
			Name:       "Desk Lamp",
			PriceCents: 4500,
			Stock:      10,
			Category:   "Office",
		})
		require.NoError(t, err)

		order, err := orderSvc.Create(ctx, userID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: p.ID, Quantity: 2}},
		})
		require.NoError(t, err)
		return orderSvc, order
	}

	t.Run("pending -> paid -> shipped emits OrderCreated, OrderPaid, OrderShipped", func(t *testing.T) {
		outboxRepo := repository.NewInMemoryOutboxRepository()
		orderSvc, order := setup(outboxRepo)

		// Cannot ship before paying
		_, err := orderSvc.Ship(ctx, order.ID, userID)
		require.ErrorIs(t, err, ErrConflict)

		// Other user gets ErrNotFound
		_, err = orderSvc.Pay(ctx, order.ID, otherUserID)
		require.ErrorIs(t, err, ErrNotFound)

		paidOrder, err := orderSvc.Pay(ctx, order.ID, userID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusPaid, paidOrder.Status)

		// Cannot pay twice
		_, err = orderSvc.Pay(ctx, order.ID, userID)
		require.ErrorIs(t, err, ErrConflict)

		shippedOrder, err := orderSvc.Ship(ctx, order.ID, userID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusShipped, shippedOrder.Status)

		// Shipped is terminal
		_, err = orderSvc.Cancel(ctx, order.ID, userID)
		require.ErrorIs(t, err, ErrConflict)
		_, err = orderSvc.Pay(ctx, order.ID, userID)
		require.ErrorIs(t, err, ErrConflict)

		events, err := outboxRepo.ListUnpublished(ctx, 10)
		require.NoError(t, err)
		require.Len(t, events, 3)
		assert.Equal(t, models.OutboxEventOrderCreated, events[0].EventType)
		assert.Equal(t, models.OutboxEventOrderPaid, events[1].EventType)
		assert.Equal(t, models.OutboxEventOrderShipped, events[2].EventType)

		var paidPayload models.OrderLifecyclePayload
		require.NoError(t, json.Unmarshal(events[1].Payload, &paidPayload))
		assert.Equal(t, models.OrderStatusPaid, paidPayload.Status)
		assert.Equal(t, models.OrderStatusPending, paidPayload.PreviousStatus)
		assert.Equal(t, int64(9000), paidPayload.TotalAmountCents)
	})

	t.Run("cancel allowed from pending and paid, terminal afterward", func(t *testing.T) {
		outboxRepo := repository.NewInMemoryOutboxRepository()
		orderSvc, order := setup(outboxRepo)

		paid, err := orderSvc.Pay(ctx, order.ID, userID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusPaid, paid.Status)

		cancelled, err := orderSvc.Cancel(ctx, order.ID, userID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusCancelled, cancelled.Status)

		_, err = orderSvc.Ship(ctx, order.ID, userID)
		require.ErrorIs(t, err, ErrConflict)
		_, err = orderSvc.Cancel(ctx, order.ID, userID)
		require.ErrorIs(t, err, ErrConflict)
	})

	t.Run("in-memory rollback restores status when outbox fails", func(t *testing.T) {
		productRepo := repository.NewInMemoryProductRepository()
		orderRepo := repository.NewInMemoryOrderRepository()
		outboxRepo := repository.NewInMemoryOutboxRepository()
		productSvc := NewProductService(productRepo)

		p, err := productSvc.Create(ctx, models.CreateProductRequest{
			Name:       "Mousepad",
			PriceCents: 1500,
			Stock:      5,
			Category:   "Accessories",
		})
		require.NoError(t, err)

		createSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(outboxRepo))
		order, err := createSvc.Create(ctx, userID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: p.ID, Quantity: 1}},
		})
		require.NoError(t, err)

		injectedErr := errors.New("outbox insert failed")
		failingSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(&failingOutboxRepo{err: injectedErr}))
		_, err = failingSvc.Pay(ctx, order.ID, userID)
		require.ErrorIs(t, err, injectedErr)

		fetched, err := createSvc.GetByID(ctx, order.ID, userID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusPending, fetched.Status)
	})

	t.Run("cancel restores stock and rolls back stock if outbox insert fails", func(t *testing.T) {
		productRepo := repository.NewInMemoryProductRepository()
		orderRepo := repository.NewInMemoryOrderRepository()
		outboxRepo := repository.NewInMemoryOutboxRepository()
		productSvc := NewProductService(productRepo)

		p, err := productSvc.Create(ctx, models.CreateProductRequest{
			Name:       "Monitor Arm",
			PriceCents: 6500,
			Stock:      10,
			Category:   "Office",
		})
		require.NoError(t, err)

		orderSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(outboxRepo))
		order, err := orderSvc.Create(ctx, userID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: p.ID, Quantity: 3}},
		})
		require.NoError(t, err)

		afterCreate, err := productSvc.GetByID(ctx, p.ID)
		require.NoError(t, err)
		assert.Equal(t, 7, afterCreate.Stock)

		// If outbox insert fails during Cancel, stock must remain 7 and order must remain pending.
		injectedErr := errors.New("outbox insert failed on cancel")
		failingSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(&failingOutboxRepo{err: injectedErr}))
		_, err = failingSvc.Cancel(ctx, order.ID, userID)
		require.ErrorIs(t, err, injectedErr)

		afterFail, err := productSvc.GetByID(ctx, p.ID)
		require.NoError(t, err)
		assert.Equal(t, 7, afterFail.Stock)

		// Successful Cancel restores stock back to 10.
		cancelled, err := orderSvc.Cancel(ctx, order.ID, userID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusCancelled, cancelled.Status)

		afterCancel, err := productSvc.GetByID(ctx, p.ID)
		require.NoError(t, err)
		assert.Equal(t, 10, afterCancel.Stock)
	})
}
