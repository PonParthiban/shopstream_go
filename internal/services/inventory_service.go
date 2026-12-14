package services

import (
	"context"
	"errors"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
)

// InventoryService defines operations for inspecting and updating product stock levels.
type InventoryService interface {
	GetByProductID(ctx context.Context, productID uuid.UUID) (*models.InventoryStatus, error)
	SetStock(ctx context.Context, productID uuid.UUID, req models.UpdateInventoryRequest) (*models.InventoryStatus, error)
}

type inventoryService struct {
	productRepo repository.ProductRepository
}

// NewInventoryService constructs an InventoryService backed by ProductRepository.
func NewInventoryService(productRepo repository.ProductRepository) InventoryService {
	return &inventoryService{productRepo: productRepo}
}

func (s *inventoryService) GetByProductID(ctx context.Context, productID uuid.UUID) (*models.InventoryStatus, error) {
	product, err := s.productRepo.GetByID(ctx, productID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("product not found")
		}
		return nil, err
	}

	return &models.InventoryStatus{
		ProductID: product.ID,
		Stock:     product.Stock,
		UpdatedAt: product.UpdatedAt,
	}, nil
}

func (s *inventoryService) SetStock(ctx context.Context, productID uuid.UUID, req models.UpdateInventoryRequest) (*models.InventoryStatus, error) {
	if req.Quantity == nil {
		return nil, NewValidationError("quantity is required")
	}
	if *req.Quantity < 0 {
		return nil, NewValidationError("quantity must be greater than or equal to 0")
	}

	product, err := s.productRepo.SetStock(ctx, productID, *req.Quantity)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("product not found")
		}
		return nil, err
	}

	return &models.InventoryStatus{
		ProductID: product.ID,
		Stock:     product.Stock,
		UpdatedAt: product.UpdatedAt,
	}, nil
}
