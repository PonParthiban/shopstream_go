package services

import (
	"context"
	"testing"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func intPtr(v int) *int {
	return &v
}

func TestInventoryService_GetAndSetStock(t *testing.T) {
	productRepo := repository.NewInMemoryProductRepository()
	productSvc := NewProductService(productRepo)
	invSvc := NewInventoryService(productRepo)
	ctx := context.Background()

	product, err := productSvc.Create(ctx, models.CreateProductRequest{
		Name:       "SSD 1TB",
		PriceCents: 9900,
		Stock:      12,
		Category:   "Storage",
	})
	require.NoError(t, err)

	status, err := invSvc.GetByProductID(ctx, product.ID)
	require.NoError(t, err)
	assert.Equal(t, product.ID, status.ProductID)
	assert.Equal(t, 12, status.Stock)

	// Set stock to 0 is allowed
	updated, err := invSvc.SetStock(ctx, product.ID, models.UpdateInventoryRequest{Quantity: intPtr(0)})
	require.NoError(t, err)
	assert.Equal(t, 0, updated.Stock)

	// Set stock to 40
	updated, err = invSvc.SetStock(ctx, product.ID, models.UpdateInventoryRequest{Quantity: intPtr(40)})
	require.NoError(t, err)
	assert.Equal(t, 40, updated.Stock)

	// Validation errors
	_, err = invSvc.SetStock(ctx, product.ID, models.UpdateInventoryRequest{Quantity: nil})
	require.ErrorIs(t, err, ErrValidation)

	_, err = invSvc.SetStock(ctx, product.ID, models.UpdateInventoryRequest{Quantity: intPtr(-1)})
	require.ErrorIs(t, err, ErrValidation)

	// Unknown product returns ErrNotFound
	_, err = invSvc.GetByProductID(ctx, uuid.New())
	require.ErrorIs(t, err, ErrNotFound)

	_, err = invSvc.SetStock(ctx, uuid.New(), models.UpdateInventoryRequest{Quantity: intPtr(5)})
	require.ErrorIs(t, err, ErrNotFound)
}
