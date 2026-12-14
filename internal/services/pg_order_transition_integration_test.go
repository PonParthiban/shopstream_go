package services

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrderService_PostgresTransitionsAndRollback_Integration(t *testing.T) {
	pool := setupServicePostgresPool(t)
	ctx := context.Background()

	userRepo := repository.NewPostgresUserRepository(pool)
	productRepo := repository.NewPostgresProductRepository(pool)
	orderRepo := repository.NewPostgresOrderRepository(pool)
	outboxRepo := repository.NewPostgresOutboxRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Transition Tester",
		Email:        "transition@example.com",
		PasswordHash: "hash",
		CreatedAt:    time.Now().UTC(),
	}
	require.NoError(t, userRepo.Create(ctx, user))

	productSvc := NewProductService(productRepo)
	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Mechanical Switch Pack",
		PriceCents: 3500,
		Stock:      20,
		Category:   "Keyboards",
	})
	require.NoError(t, err)

	orderSvc := NewOrderService(
		orderRepo,
		productRepo,
		WithOrderTransactor(txManager),
		WithOrderOutbox(outboxRepo),
	)

	t.Run("transition outbox failure rolls back orders.status in Postgres", func(t *testing.T) {
		order, err := orderSvc.Create(ctx, user.ID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 1}},
		})
		require.NoError(t, err)

		// Clear OrderCreated row so we can assert 0 new outbox rows after failed transition.
		_, err = pool.Exec(ctx, "TRUNCATE TABLE outbox_events")
		require.NoError(t, err)

		injectedErr := errors.New("forced outbox failure on pay")
		failingSvc := NewOrderService(
			orderRepo,
			productRepo,
			WithOrderTransactor(txManager),
			WithOrderOutbox(&failingOutboxRepo{err: injectedErr}),
		)

		_, err = failingSvc.Pay(ctx, order.ID, user.ID)
		require.ErrorIs(t, err, injectedErr)

		// Order must still be pending in Postgres and outbox_events must have 0 rows.
		persisted, err := orderSvc.GetByID(ctx, order.ID, user.ID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusPending, persisted.Status, "status change must roll back when outbox insert fails")

		var outboxCount int
		require.NoError(t, pool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&outboxCount))
		assert.Equal(t, 0, outboxCount)
	})

	t.Run("pay and ship persist status and matching outbox events atomically", func(t *testing.T) {
		_, err := pool.Exec(ctx, "TRUNCATE TABLE outbox_events")
		require.NoError(t, err)

		order, err := orderSvc.Create(ctx, user.ID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 2}},
		})
		require.NoError(t, err)

		paid, err := orderSvc.Pay(ctx, order.ID, user.ID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusPaid, paid.Status)

		shipped, err := orderSvc.Ship(ctx, order.ID, user.ID)
		require.NoError(t, err)
		assert.Equal(t, models.OrderStatusShipped, shipped.Status)

		events, err := outboxRepo.ListUnpublished(ctx, 10)
		require.NoError(t, err)
		require.Len(t, events, 3)
		assert.Equal(t, models.OutboxEventOrderCreated, events[0].EventType)
		assert.Equal(t, models.OutboxEventOrderPaid, events[1].EventType)
		assert.Equal(t, models.OutboxEventOrderShipped, events[2].EventType)

		var shippedPayload models.OrderLifecyclePayload
		require.NoError(t, json.Unmarshal(events[2].Payload, &shippedPayload))
		assert.Equal(t, models.OrderStatusShipped, shippedPayload.Status)
		assert.Equal(t, models.OrderStatusPaid, shippedPayload.PreviousStatus)
	})

	t.Run("concurrent Pay transitions only succeed once", func(t *testing.T) {
		_, err := pool.Exec(ctx, "TRUNCATE TABLE outbox_events")
		require.NoError(t, err)

		order, err := orderSvc.Create(ctx, user.ID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 1}},
		})
		require.NoError(t, err)

		const goroutines = 10
		var (
			wg        sync.WaitGroup
			succeeded atomic.Int64
			conflicts atomic.Int64
		)
		start := make(chan struct{})
		for i := 0; i < goroutines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := orderSvc.Pay(ctx, order.ID, user.ID)
				if err == nil {
					succeeded.Add(1)
				} else {
					assert.ErrorIs(t, err, ErrConflict)
					conflicts.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		assert.Equal(t, int64(1), succeeded.Load())
		assert.Equal(t, int64(goroutines-1), conflicts.Load())
	})

	t.Run("cancel restores stock atomically and concurrent cancels never double-restore", func(t *testing.T) {
		_, err := pool.Exec(ctx, "TRUNCATE TABLE outbox_events")
		require.NoError(t, err)

		beforeProduct, err := productSvc.GetByID(ctx, product.ID)
		require.NoError(t, err)
		initialStock := beforeProduct.Stock

		order, err := orderSvc.Create(ctx, user.ID, models.CreateOrderRequest{
			Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 4}},
		})
		require.NoError(t, err)

		afterCreate, err := productSvc.GetByID(ctx, product.ID)
		require.NoError(t, err)
		assert.Equal(t, initialStock-4, afterCreate.Stock)

		// Outbox failure on Cancel rolls back both status and stock restoration.
		injectedErr := errors.New("forced outbox failure on cancel")
		failingSvc := NewOrderService(
			orderRepo,
			productRepo,
			WithOrderTransactor(txManager),
			WithOrderOutbox(&failingOutboxRepo{err: injectedErr}),
		)
		_, err = failingSvc.Cancel(ctx, order.ID, user.ID)
		require.ErrorIs(t, err, injectedErr)

		afterFailedCancel, err := productSvc.GetByID(ctx, product.ID)
		require.NoError(t, err)
		assert.Equal(t, initialStock-4, afterFailedCancel.Stock)

		// Concurrent Cancel calls: only one wins and restores stock once.
		const goroutines = 8
		var (
			wg        sync.WaitGroup
			succeeded atomic.Int64
			conflicts atomic.Int64
		)
		start := make(chan struct{})
		for i := 0; i < goroutines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := orderSvc.Cancel(ctx, order.ID, user.ID)
				if err == nil {
					succeeded.Add(1)
				} else {
					assert.ErrorIs(t, err, ErrConflict)
					conflicts.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		assert.Equal(t, int64(1), succeeded.Load())
		assert.Equal(t, int64(goroutines-1), conflicts.Load())

		afterCancel, err := productSvc.GetByID(ctx, product.ID)
		require.NoError(t, err)
		assert.Equal(t, initialStock, afterCancel.Stock, "stock must be restored exactly once to pre-order level")
	})
}
