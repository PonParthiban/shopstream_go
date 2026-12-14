package services

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/migrations"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const defaultServiceTestDatabaseURL = "postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"

func setupServicePostgresPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping Postgres integration test; set INTEGRATION_TESTS=true to run")
	}

	dbURL := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dbURL == "" {
		dbURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	}
	if dbURL == "" {
		dbURL = defaultServiceTestDatabaseURL
	}

	sourceDriver, err := iofs.New(migrations.FS, ".")
	require.NoError(t, err)

	migrateURL := strings.Replace(strings.Replace(dbURL, "postgresql://", "pgx5://", 1), "postgres://", "pgx5://", 1)
	m, err := migrate.NewWithSourceInstance("iofs", sourceDriver, migrateURL)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = m.Close() })
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		require.NoError(t, err)
	}

	ctx := context.Background()
	pool, err := repository.NewPGXPool(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, "TRUNCATE TABLE notifications, processed_events, outbox_events, order_items, orders, products, users CASCADE")
	require.NoError(t, err)

	return pool
}

func TestOrderService_PostgresConcurrentOrdersNeverOversell_Integration(t *testing.T) {
	pool := setupServicePostgresPool(t)
	ctx := context.Background()

	userRepo := repository.NewPostgresUserRepository(pool)
	productRepo := repository.NewPostgresProductRepository(pool)
	orderRepo := repository.NewPostgresOrderRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)

	productSvc := NewProductService(productRepo)
	orderSvc := NewOrderService(orderRepo, productRepo, WithOrderTransactor(txManager))

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Concurrency Tester",
		Email:        "concurrent@example.com",
		PasswordHash: "hash",
		CreatedAt:    time.Now().UTC(),
	}
	require.NoError(t, userRepo.Create(ctx, user))

	const initialStock = 10
	const goroutines = 50

	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Limited Edition Console",
		PriceCents: 49900,
		Stock:      initialStock,
		Category:   "Gaming",
	})
	require.NoError(t, err)

	var (
		wg          sync.WaitGroup
		successQty  atomic.Int64
		orderCount  atomic.Int64
		stockErrors atomic.Int64
	)

	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start

			qty := 1
			if idx%3 == 0 {
				qty = 2
			}
			order, err := orderSvc.Create(ctx, user.ID, models.CreateOrderRequest{
				Items: []models.OrderItemRequest{
					{ProductID: product.ID, Quantity: qty},
				},
			})
			if err == nil {
				orderCount.Add(1)
				successQty.Add(int64(order.Items[0].Quantity))
			} else {
				assert.ErrorIs(t, err, ErrInsufficientStock)
				stockErrors.Add(1)
			}
		}(i)
	}

	close(start)
	wg.Wait()

	finalProduct, err := productSvc.GetByID(ctx, product.ID)
	require.NoError(t, err)

	assert.GreaterOrEqual(t, finalProduct.Stock, 0, "Postgres stock must never go negative")
	assert.LessOrEqual(t, successQty.Load(), int64(initialStock), "total sold must never exceed initial stock")
	assert.Equal(t, int64(initialStock), successQty.Load()+int64(finalProduct.Stock), "sold + remaining must equal initial stock")
	assert.Equal(t, int64(goroutines), orderCount.Load()+stockErrors.Load())
	assert.Greater(t, orderCount.Load(), int64(0))
	assert.Greater(t, stockErrors.Load(), int64(0))

	persistedOrders, err := orderSvc.ListByUser(ctx, user.ID, 100, 0)
	require.NoError(t, err)
	assert.Len(t, persistedOrders, int(orderCount.Load()))
}
