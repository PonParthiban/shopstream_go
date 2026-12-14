package services

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrderService_PostgresOutboxTransactionalInsertAndRollback_Integration(t *testing.T) {
	pool := setupServicePostgresPool(t)
	ctx := context.Background()

	userRepo := repository.NewPostgresUserRepository(pool)
	productRepo := repository.NewPostgresProductRepository(pool)
	orderRepo := repository.NewPostgresOrderRepository(pool)
	outboxRepo := repository.NewPostgresOutboxRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Outbox Tester",
		Email:        "outbox@example.com",
		PasswordHash: "hash",
		CreatedAt:    time.Now().UTC(),
	}
	require.NoError(t, userRepo.Create(ctx, user))

	productSvc := NewProductService(productRepo)
	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Monitor Stand",
		PriceCents: 7500,
		Stock:      10,
		Category:   "Office",
	})
	require.NoError(t, err)

	t.Run("successful order commits exactly one outbox event", func(t *testing.T) {
		orderSvc := NewOrderService(
			orderRepo,
			productRepo,
			WithOrderTransactor(txManager),
			WithOrderOutbox(outboxRepo),
		)

		order, err := orderSvc.Create(ctx, user.ID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 2}},
		})
		require.NoError(t, err)

		events, err := outboxRepo.ListUnpublished(ctx, 10)
		require.NoError(t, err)
		require.Len(t, events, 1)
		assert.Equal(t, models.OutboxAggregateOrder, events[0].AggregateType)
		assert.Equal(t, order.ID, events[0].AggregateID)
		assert.Equal(t, models.OutboxEventOrderCreated, events[0].EventType)
		assert.Nil(t, events[0].PublishedAt)

		var payloadOrder models.Order
		require.NoError(t, json.Unmarshal(events[0].Payload, &payloadOrder))
		assert.Equal(t, order.ID, payloadOrder.ID)
		assert.Equal(t, int64(15000), payloadOrder.TotalAmountCents)
		require.Len(t, payloadOrder.Items, 1)
		assert.Equal(t, product.ID, payloadOrder.Items[0].ProductID)
	})

	t.Run("outbox failure rolls back stock, order, and order_items", func(t *testing.T) {
		_, err := pool.Exec(ctx, "TRUNCATE TABLE outbox_events, order_items, orders CASCADE")
		require.NoError(t, err)

		injectedErr := errors.New("forced outbox insert failure")
		failingSvc := NewOrderService(
			orderRepo,
			productRepo,
			WithOrderTransactor(txManager),
			WithOrderOutbox(&failingOutboxRepo{err: injectedErr}),
		)

		beforeProduct, err := productSvc.GetByID(ctx, product.ID)
		require.NoError(t, err)
		stockBefore := beforeProduct.Stock

		_, err = failingSvc.Create(ctx, user.ID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 3}},
		})
		require.ErrorIs(t, err, injectedErr)

		// Verify product stock was rolled back
		afterProduct, err := productSvc.GetByID(ctx, product.ID)
		require.NoError(t, err)
		assert.Equal(t, stockBefore, afterProduct.Stock, "product stock must be rolled back when outbox insert fails")

		// Verify 0 orders, 0 order_items, and 0 outbox_events exist in Postgres
		var orderCount, itemCount, outboxCount int
		require.NoError(t, pool.QueryRow(ctx, "SELECT COUNT(*) FROM orders").Scan(&orderCount))
		require.NoError(t, pool.QueryRow(ctx, "SELECT COUNT(*) FROM order_items").Scan(&itemCount))
		require.NoError(t, pool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&outboxCount))
		assert.Equal(t, 0, orderCount, "orders table must have 0 rows after rollback")
		assert.Equal(t, 0, itemCount, "order_items table must have 0 rows after rollback")
		assert.Equal(t, 0, outboxCount, "outbox_events table must have 0 rows after rollback")
	})
}
