package services

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
)

const (
	minProductNameLen = 1
	maxProductNameLen = 200
	maxDescriptionLen = 2000
	minCategoryLen    = 1
	maxCategoryLen    = 100
)

// ProductService defines business operations for managing products.
type ProductService interface {
	Create(ctx context.Context, req models.CreateProductRequest) (*models.Product, error)
	GetByID(ctx context.Context, id uuid.UUID) (*models.Product, error)
	List(ctx context.Context, limit, offset int) ([]models.Product, error)
	Update(ctx context.Context, id uuid.UUID, req models.UpdateProductRequest) (*models.Product, error)
	Delete(ctx context.Context, id uuid.UUID) error
}

type productService struct {
	repo repository.ProductRepository
}

// NewProductService constructs a ProductService backed by the given ProductRepository.
func NewProductService(repo repository.ProductRepository) ProductService {
	return &productService{repo: repo}
}

func (s *productService) Create(ctx context.Context, req models.CreateProductRequest) (*models.Product, error) {
	cleaned, err := normalizeAndValidateProductInput(req.Name, req.Description, req.PriceCents, req.Stock, req.Category)
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	product := &models.Product{
		ID:          uuid.New(),
		Name:        cleaned.name,
		Description: cleaned.description,
		PriceCents:  req.PriceCents,
		Stock:       req.Stock,
		Category:    cleaned.category,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	if err := s.repo.Create(ctx, product); err != nil {
		if errors.Is(err, repository.ErrConflict) {
			return nil, NewConflictError("CONFLICT", "product already exists")
		}
		return nil, err
	}

	return product, nil
}

func (s *productService) GetByID(ctx context.Context, id uuid.UUID) (*models.Product, error) {
	product, err := s.repo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("product not found")
		}
		return nil, err
	}
	return product, nil
}

func (s *productService) List(ctx context.Context, limit, offset int) ([]models.Product, error) {
	if limit <= 0 {
		limit = models.DefaultPageLimit
	}
	if limit > models.MaxPageLimit {
		limit = models.MaxPageLimit
	}
	if offset < 0 {
		offset = 0
	}
	return s.repo.List(ctx, limit, offset)
}

func (s *productService) Update(ctx context.Context, id uuid.UUID, req models.UpdateProductRequest) (*models.Product, error) {
	cleaned, err := normalizeAndValidateProductInput(req.Name, req.Description, req.PriceCents, req.Stock, req.Category)
	if err != nil {
		return nil, err
	}

	existing, err := s.repo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("product not found")
		}
		return nil, err
	}

	existing.Name = cleaned.name
	existing.Description = cleaned.description
	existing.PriceCents = req.PriceCents
	existing.Stock = req.Stock
	existing.Category = cleaned.category
	existing.UpdatedAt = time.Now().UTC()

	if err := s.repo.Update(ctx, existing); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("product not found")
		}
		return nil, err
	}

	return existing, nil
}

func (s *productService) Delete(ctx context.Context, id uuid.UUID) error {
	if err := s.repo.Delete(ctx, id); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return NewNotFoundError("product not found")
		}
		return err
	}
	return nil
}

type validatedProductFields struct {
	name        string
	description string
	category    string
}

func normalizeAndValidateProductInput(name, description string, priceCents int64, stock int, category string) (validatedProductFields, error) {
	trimmedName := strings.TrimSpace(name)
	trimmedDesc := strings.TrimSpace(description)
	trimmedCategory := strings.TrimSpace(category)

	nameLen := utf8.RuneCountInString(trimmedName)
	if nameLen < minProductNameLen || nameLen > maxProductNameLen {
		return validatedProductFields{}, NewValidationError(
			fmt.Sprintf("name is required and must be between %d and %d characters", minProductNameLen, maxProductNameLen),
		)
	}

	if utf8.RuneCountInString(trimmedDesc) > maxDescriptionLen {
		return validatedProductFields{}, NewValidationError(
			fmt.Sprintf("description must not exceed %d characters", maxDescriptionLen),
		)
	}

	if priceCents <= 0 {
		return validatedProductFields{}, NewValidationError("price_cents must be greater than 0")
	}

	if stock < 0 {
		return validatedProductFields{}, NewValidationError("stock must be greater than or equal to 0")
	}

	catLen := utf8.RuneCountInString(trimmedCategory)
	if catLen < minCategoryLen || catLen > maxCategoryLen {
		return validatedProductFields{}, NewValidationError(
			fmt.Sprintf("category is required and must be between %d and %d characters", minCategoryLen, maxCategoryLen),
		)
	}

	return validatedProductFields{
		name:        trimmedName,
		description: trimmedDesc,
		category:    trimmedCategory,
	}, nil
}
