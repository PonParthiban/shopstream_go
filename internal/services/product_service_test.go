package services

import (
	"context"
	"strings"
	"testing"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProductService_CreateAndUpdateValidation(t *testing.T) {
	repo := repository.NewInMemoryProductRepository()
	svc := NewProductService(repo)
	ctx := context.Background()

	tests := []struct {
		name    string
		req     models.CreateProductRequest
		wantErr error
	}{
		{
			name: "valid product with zero stock",
			req: models.CreateProductRequest{
				Name:        "  Mechanical Keyboard  ",
				Description: "  Tactile switches  ",
				PriceCents:  12999,
				Stock:       0,
				Category:    "  Peripherals  ",
			},
			wantErr: nil,
		},
		{
			name: "empty name",
			req: models.CreateProductRequest{
				Name:       "   ",
				PriceCents: 100,
				Stock:      5,
				Category:   "Electronics",
			},
			wantErr: ErrValidation,
		},
		{
			name: "name exceeds max length",
			req: models.CreateProductRequest{
				Name:       strings.Repeat("a", 201),
				PriceCents: 100,
				Stock:      5,
				Category:   "Electronics",
			},
			wantErr: ErrValidation,
		},
		{
			name: "non-positive price",
			req: models.CreateProductRequest{
				Name:       "Mouse",
				PriceCents: 0,
				Stock:      5,
				Category:   "Electronics",
			},
			wantErr: ErrValidation,
		},
		{
			name: "negative stock",
			req: models.CreateProductRequest{
				Name:       "Mouse",
				PriceCents: 1500,
				Stock:      -1,
				Category:   "Electronics",
			},
			wantErr: ErrValidation,
		},
		{
			name: "missing category",
			req: models.CreateProductRequest{
				Name:       "Mouse",
				PriceCents: 1500,
				Stock:      5,
				Category:   "",
			},
			wantErr: ErrValidation,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			product, err := svc.Create(ctx, tc.req)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				assert.Nil(t, product)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, product)
			assert.NotEqual(t, uuid.Nil, product.ID)
			assert.Equal(t, "Mechanical Keyboard", product.Name)
			assert.Equal(t, "Tactile switches", product.Description)
			assert.Equal(t, "Peripherals", product.Category)
		})
	}
}

func TestProductService_Lifecycle(t *testing.T) {
	repo := repository.NewInMemoryProductRepository()
	svc := NewProductService(repo)
	ctx := context.Background()

	created, err := svc.Create(ctx, models.CreateProductRequest{
		Name:        "USB-C Hub",
		Description: "7-in-1 adapter",
		PriceCents:  4999,
		Stock:       25,
		Category:    "Accessories",
	})
	require.NoError(t, err)

	fetched, err := svc.GetByID(ctx, created.ID)
	require.NoError(t, err)
	assert.Equal(t, created.ID, fetched.ID)

	updated, err := svc.Update(ctx, created.ID, models.UpdateProductRequest{
		Name:        "USB-C Hub Pro",
		Description: "8-in-1 adapter",
		PriceCents:  5999,
		Stock:       15,
		Category:    "Accessories",
	})
	require.NoError(t, err)
	assert.Equal(t, "USB-C Hub Pro", updated.Name)
	assert.Equal(t, created.CreatedAt, updated.CreatedAt)
	assert.False(t, updated.UpdatedAt.Before(created.UpdatedAt))

	list, err := svc.List(ctx, 500, -5)
	require.NoError(t, err)
	require.Len(t, list, 1)

	require.NoError(t, svc.Delete(ctx, created.ID))

	_, err = svc.GetByID(ctx, created.ID)
	assert.ErrorIs(t, err, ErrNotFound)

	_, err = svc.Update(ctx, uuid.New(), models.UpdateProductRequest{
		Name:       "Missing",
		PriceCents: 100,
		Stock:      1,
		Category:   "Misc",
	})
	assert.ErrorIs(t, err, ErrNotFound)

	assert.ErrorIs(t, svc.Delete(ctx, uuid.New()), ErrNotFound)
}
