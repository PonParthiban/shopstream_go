package repository

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seedTestUserAndProducts(t *testing.T, userRepo UserRepository, productRepo ProductRepository, stocks ...int) (*models.User, []*models.Product) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Order Tester",
		Email:        uuid.NewString() + "@example.com",
		PasswordHash: "hash",
		CreatedAt:    now,
	}
	require.NoError(t, userRepo.Create(ctx, user))

	products := make([]*models.Product, 0, len(stocks))
	for i, stock := range stocks {
		p := &models.Product{
			ID:          uuid.New(),
			Name:        "Product " + uuid.NewString()[:8],
			Description: "Test item",
			PriceCents:  int64(1000 * (i + 1)),
			Stock:       stock,
			Category:    "Test",
			CreatedAt:   now.Add(time.Duration(i) * time.Millisecond),
			UpdatedAt:   now.Add(time.Duration(i) * time.Millisecond),
		}
		require.NoError(t, productRepo.Create(ctx, p))
		products = append(products, p)
	}
	return user, products
}

func TestPostgresOrderRepository_TransactionAndRollback_Integration(t *testing.T) {
	pool := setupTestPostgresPool(t)
	userRepo := NewPostgresUserRepository(pool)
	productRepo := NewPostgresProductRepository(pool)
	orderRepo := NewPostgresOrderRepository(pool)
	txManager := NewPostgresTransactor(pool)
	ctx := context.Background()

	userA, products := seedTestUserAndProducts(t, userRepo, productRepo, 5, 1)
	userB, _ := seedTestUserAndProducts(t, userRepo, productRepo)

	// 1. Atomic rollback when second item has insufficient stock
	err := txManager.WithinTransaction(ctx, func(txCtx context.Context) error {
		_, err := productRepo.DeductStockBatch(txCtx, []models.OrderItemRequest{
			{ProductID: products[0].ID, Quantity: 2},
			{ProductID: products[1].ID, Quantity: 2}, // only 1 in stock
		})
		return err
	})
	require.ErrorIs(t, err, ErrInsufficientStock)

	p0AfterFail, err := productRepo.GetByID(ctx, products[0].ID)
	require.NoError(t, err)
	assert.Equal(t, 5, p0AfterFail.Stock, "first product stock must be rolled back")

	// 2. Atomic rollback when order insert fails (invalid user_id FK) after DeductStockBatch succeeds
	err = txManager.WithinTransaction(ctx, func(txCtx context.Context) error {
		snapshots, err := productRepo.DeductStockBatch(txCtx, []models.OrderItemRequest{
			{ProductID: products[0].ID, Quantity: 2},
		})
		if err != nil {
			return err
		}
		badOrder := &models.Order{
			ID:               uuid.New(),
			UserID:           uuid.New(), // does not exist in users table
			Items:            []models.OrderItem{{ProductID: products[0].ID, Quantity: 2, UnitPriceCents: snapshots[products[0].ID].PriceCents}},
			TotalAmountCents: 2000,
			Status:           models.OrderStatusPending,
			CreatedAt:        time.Now().UTC(),
		}
		return orderRepo.Create(txCtx, badOrder)
	})
	require.Error(t, err)

	p0AfterOrderFail, err := productRepo.GetByID(ctx, products[0].ID)
	require.NoError(t, err)
	assert.Equal(t, 5, p0AfterOrderFail.Stock, "stock deduction must roll back when order insert fails")

	// 3. Successful atomic order creation + ownership isolation + pagination
	var createdOrder *models.Order
	err = txManager.WithinTransaction(ctx, func(txCtx context.Context) error {
		itemsReq := []models.OrderItemRequest{
			{ProductID: products[0].ID, Quantity: 2},
			{ProductID: products[1].ID, Quantity: 1},
		}
		snapshots, err := productRepo.DeductStockBatch(txCtx, itemsReq)
		if err != nil {
			return err
		}
		createdOrder = &models.Order{
			ID:     uuid.New(),
			UserID: userA.ID,
			Items: []models.OrderItem{
				{ProductID: products[0].ID, Quantity: 2, UnitPriceCents: snapshots[products[0].ID].PriceCents},
				{ProductID: products[1].ID, Quantity: 1, UnitPriceCents: snapshots[products[1].ID].PriceCents},
			},
			TotalAmountCents: 4000,
			Status:           models.OrderStatusPending,
			CreatedAt:        time.Now().UTC().Truncate(time.Microsecond),
		}
		return orderRepo.Create(txCtx, createdOrder)
	})
	require.NoError(t, err)

	fetched, err := orderRepo.GetByIDAndUser(ctx, createdOrder.ID, userA.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(4000), fetched.TotalAmountCents)
	require.Len(t, fetched.Items, 2)
	assert.Equal(t, products[0].ID, fetched.Items[0].ProductID)
	assert.Equal(t, products[1].ID, fetched.Items[1].ProductID)

	// Other user gets ErrNotFound
	_, err = orderRepo.GetByIDAndUser(ctx, createdOrder.ID, userB.ID)
	assert.ErrorIs(t, err, ErrNotFound)

	listA, err := orderRepo.ListByUser(ctx, userA.ID, 10, 0)
	require.NoError(t, err)
	require.Len(t, listA, 1)
	assert.Len(t, listA[0].Items, 2)

	listB, err := orderRepo.ListByUser(ctx, userB.ID, 10, 0)
	require.NoError(t, err)
	assert.NotNil(t, listB)
	assert.Empty(t, listB)
}

func TestPostgresOrderRepository_ConcurrentDeadlockFree_Integration(t *testing.T) {
	pool := setupTestPostgresPool(t)
	userRepo := NewPostgresUserRepository(pool)
	productRepo := NewPostgresProductRepository(pool)
	orderRepo := NewPostgresOrderRepository(pool)
	txManager := NewPostgresTransactor(pool)
	ctx := context.Background()

	user, products := seedTestUserAndProducts(t, userRepo, productRepo, 20, 20)

	var (
		wg        sync.WaitGroup
		succeeded atomic.Int64
	)

	start := make(chan struct{})
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start

			// Alternate item order across goroutines to exercise deadlock-free sorted locking
			items := []models.OrderItemRequest{
				{ProductID: products[0].ID, Quantity: 1},
				{ProductID: products[1].ID, Quantity: 1},
			}
			if idx%2 == 1 {
				items[0], items[1] = items[1], items[0]
			}

			err := txManager.WithinTransaction(ctx, func(txCtx context.Context) error {
				snapshots, err := productRepo.DeductStockBatch(txCtx, items)
				if err != nil {
					return err
				}
				o := &models.Order{
					ID:     uuid.New(),
					UserID: user.ID,
					Items: []models.OrderItem{
						{ProductID: items[0].ProductID, Quantity: 1, UnitPriceCents: snapshots[items[0].ProductID].PriceCents},
						{ProductID: items[1].ProductID, Quantity: 1, UnitPriceCents: snapshots[items[1].ProductID].PriceCents},
					},
					TotalAmountCents: 3000,
					Status:           models.OrderStatusPending,
					CreatedAt:        time.Now().UTC(),
				}
				return orderRepo.Create(txCtx, o)
			})
			if err == nil {
				succeeded.Add(1)
			} else {
				assert.ErrorIs(t, err, ErrInsufficientStock)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int64(20), succeeded.Load())
	p0, err := productRepo.GetByID(ctx, products[0].ID)
	require.NoError(t, err)
	p1, err := productRepo.GetByID(ctx, products[1].ID)
	require.NoError(t, err)
	assert.Equal(t, 0, p0.Stock)
	assert.Equal(t, 0, p1.Stock)
}
