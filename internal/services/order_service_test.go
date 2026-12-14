package services

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrderService_ValidationAndAllOrNothing(t *testing.T) {
	productRepo := repository.NewInMemoryProductRepository()
	orderRepo := repository.NewInMemoryOrderRepository()
	productSvc := NewProductService(productRepo)
	orderSvc := NewOrderService(orderRepo, productRepo)
	ctx := context.Background()

	userID := uuid.New()
	otherUserID := uuid.New()

	p1, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Keyboard",
		PriceCents: 10000,
		Stock:      5,
		Category:   "Peripherals",
	})
	require.NoError(t, err)

	p2, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Mouse",
		PriceCents: 2500,
		Stock:      1,
		Category:   "Peripherals",
	})
	require.NoError(t, err)

	validationCases := []struct {
		name string
		req  models.CreateOrderRequest
	}{
		{
			name: "empty items",
			req:  models.CreateOrderRequest{Items: nil},
		},
		{
			name: "nil product ID",
			req: models.CreateOrderRequest{Items: []models.OrderItemRequest{
				{ProductID: uuid.Nil, Quantity: 1},
			}},
		},
		{
			name: "zero quantity",
			req: models.CreateOrderRequest{Items: []models.OrderItemRequest{
				{ProductID: p1.ID, Quantity: 0},
			}},
		},
		{
			name: "excessive quantity",
			req: models.CreateOrderRequest{Items: []models.OrderItemRequest{
				{ProductID: p1.ID, Quantity: 1001},
			}},
		},
		{
			name: "duplicate product lines",
			req: models.CreateOrderRequest{Items: []models.OrderItemRequest{
				{ProductID: p1.ID, Quantity: 1},
				{ProductID: p1.ID, Quantity: 2},
			}},
		},
	}

	for _, tc := range validationCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := orderSvc.Create(ctx, userID, tc.req)
			require.ErrorIs(t, err, ErrValidation)
		})
	}

	// All-or-nothing: p1 has enough stock (2 <= 5), p2 does not (2 > 1).
	_, err = orderSvc.Create(ctx, userID, models.CreateOrderRequest{
		Items: []models.OrderItemRequest{
			{ProductID: p1.ID, Quantity: 2},
			{ProductID: p2.ID, Quantity: 2},
		},
	})
	require.ErrorIs(t, err, ErrInsufficientStock)

	// Verify p1 stock was NOT deducted.
	p1AfterFail, err := productSvc.GetByID(ctx, p1.ID)
	require.NoError(t, err)
	assert.Equal(t, 5, p1AfterFail.Stock)

	// Unknown product fails without deducting p1 stock.
	_, err = orderSvc.Create(ctx, userID, models.CreateOrderRequest{
		Items: []models.OrderItemRequest{
			{ProductID: p1.ID, Quantity: 1},
			{ProductID: uuid.New(), Quantity: 1},
		},
	})
	require.ErrorIs(t, err, ErrNotFound)
	p1AfterMissing, err := productSvc.GetByID(ctx, p1.ID)
	require.NoError(t, err)
	assert.Equal(t, 5, p1AfterMissing.Stock)

	// Successful multi-item order computes server prices & deducts stock.
	order, err := orderSvc.Create(ctx, userID, models.CreateOrderRequest{
		Items: []models.OrderItemRequest{
			{ProductID: p1.ID, Quantity: 2},
			{ProductID: p2.ID, Quantity: 1},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, models.OrderStatusPending, order.Status)
	assert.Equal(t, int64(22500), order.TotalAmountCents)
	require.Len(t, order.Items, 2)
	assert.Equal(t, int64(10000), order.Items[0].UnitPriceCents)
	assert.Equal(t, int64(2500), order.Items[1].UnitPriceCents)

	p1AfterOrder, _ := productSvc.GetByID(ctx, p1.ID)
	p2AfterOrder, _ := productSvc.GetByID(ctx, p2.ID)
	assert.Equal(t, 3, p1AfterOrder.Stock)
	assert.Equal(t, 0, p2AfterOrder.Stock)

	// Other user cannot access the order (returns ErrNotFound).
	_, err = orderSvc.GetByID(ctx, order.ID, otherUserID)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestOrderService_ConcurrentOrdersNeverOversell(t *testing.T) {
	productRepo := repository.NewInMemoryProductRepository()
	orderRepo := repository.NewInMemoryOrderRepository()
	productSvc := NewProductService(productRepo)
	orderSvc := NewOrderService(orderRepo, productRepo)
	ctx := context.Background()

	const initialStock = 10
	const goroutines = 60

	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Limited GPU",
		PriceCents: 79900,
		Stock:      initialStock,
		Category:   "Hardware",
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
			order, err := orderSvc.Create(ctx, uuid.New(), models.CreateOrderRequest{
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

	assert.GreaterOrEqual(t, finalProduct.Stock, 0, "stock must never go negative")
	assert.LessOrEqual(t, successQty.Load(), int64(initialStock), "total sold must never exceed initial stock")
	assert.Equal(t, int64(initialStock), successQty.Load()+int64(finalProduct.Stock), "sold + remaining must equal initial stock")
	assert.Equal(t, int64(goroutines), orderCount.Load()+stockErrors.Load())
	assert.Greater(t, orderCount.Load(), int64(0))
	assert.Greater(t, stockErrors.Load(), int64(0))
}
