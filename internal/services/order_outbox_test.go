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

type failingOutboxRepo struct {
	err error
}

func (f *failingOutboxRepo) Insert(context.Context, *models.OutboxEvent) error {
	return f.err
}

func (f *failingOutboxRepo) ListUnpublished(context.Context, int) ([]models.OutboxEvent, error) {
	return nil, nil
}

func (f *failingOutboxRepo) MarkPublished(context.Context, uuid.UUID, time.Time) error {
	return nil
}

func TestOrderService_OutboxInsertUnit(t *testing.T) {
	productRepo := repository.NewInMemoryProductRepository()
	orderRepo := repository.NewInMemoryOrderRepository()
	outboxRepo := repository.NewInMemoryOutboxRepository()
	productSvc := NewProductService(productRepo)
	orderSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(outboxRepo))
	ctx := context.Background()

	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Studio Headphones",
		PriceCents: 19900,
		Stock:      5,
		Category:   "Audio",
	})
	require.NoError(t, err)

	userID := uuid.New()
	order, err := orderSvc.Create(ctx, userID, models.CreateOrderRequest{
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

	var decoded models.Order
	require.NoError(t, json.Unmarshal(events[0].Payload, &decoded))
	assert.Equal(t, order.ID, decoded.ID)
	assert.Equal(t, order.TotalAmountCents, decoded.TotalAmountCents)
	require.Len(t, decoded.Items, 1)
	assert.Equal(t, 2, decoded.Items[0].Quantity)
}

func TestOrderService_OutboxFailureRestoresInMemoryStock(t *testing.T) {
	productRepo := repository.NewInMemoryProductRepository()
	orderRepo := repository.NewInMemoryOrderRepository()
	productSvc := NewProductService(productRepo)
	injectedErr := errors.New("simulated outbox failure")
	orderSvc := NewOrderService(orderRepo, productRepo, WithOrderOutbox(&failingOutboxRepo{err: injectedErr}))
	ctx := context.Background()

	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "Microphone",
		PriceCents: 9900,
		Stock:      5,
		Category:   "Audio",
	})
	require.NoError(t, err)

	_, err = orderSvc.Create(ctx, uuid.New(), models.CreateOrderRequest{
		Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 3}},
	})
	require.ErrorIs(t, err, injectedErr)

	after, err := productSvc.GetByID(ctx, product.ID)
	require.NoError(t, err)
	assert.Equal(t, 5, after.Stock)
}
