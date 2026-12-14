package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
)

const (
	maxOrderItems        = 100
	maxOrderItemQuantity = 1000
)

// OrderService defines business operations for creating and querying customer orders.
type OrderService interface {
	Create(ctx context.Context, userID uuid.UUID, req models.CreateOrderRequest) (*models.Order, error)
	GetByID(ctx context.Context, id, userID uuid.UUID) (*models.Order, error)
	ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Order, error)
	Pay(ctx context.Context, id, userID uuid.UUID) (*models.Order, error)
	Ship(ctx context.Context, id, userID uuid.UUID) (*models.Order, error)
	Cancel(ctx context.Context, id, userID uuid.UUID) (*models.Order, error)
}

type orderService struct {
	orderRepo   repository.OrderRepository
	productRepo repository.ProductRepository
	outboxRepo  repository.OutboxRepository
	transactor  repository.Transactor
}

// OrderServiceOption configures optional dependencies on OrderService.
type OrderServiceOption func(*orderService)

// WithOrderTransactor configures a unit-of-work transaction manager for order creation.
func WithOrderTransactor(tx repository.Transactor) OrderServiceOption {
	return func(s *orderService) {
		s.transactor = tx
	}
}

// WithOrderOutbox configures the transactional outbox repository for OrderCreated events.
func WithOrderOutbox(outbox repository.OutboxRepository) OrderServiceOption {
	return func(s *orderService) {
		s.outboxRepo = outbox
	}
}

// NewOrderService constructs an OrderService backed by order and product repositories.
func NewOrderService(orderRepo repository.OrderRepository, productRepo repository.ProductRepository, opts ...OrderServiceOption) OrderService {
	s := &orderService{
		orderRepo:   orderRepo,
		productRepo: productRepo,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func (s *orderService) Create(ctx context.Context, userID uuid.UUID, req models.CreateOrderRequest) (*models.Order, error) {
	if userID == uuid.Nil {
		return nil, NewUnauthorizedError("authentication required")
	}

	if err := validateOrderRequest(req); err != nil {
		return nil, err
	}

	// Unit-of-work boundary: when a Transactor is configured (PostgreSQL),
	// stock locking/deduction and order/order_items inserts execute in a single transaction.
	var createdOrder *models.Order
	runUnit := func(txCtx context.Context) error {
		snapshots, err := s.productRepo.DeductStockBatch(txCtx, req.Items)
		if err != nil {
			switch {
			case errors.Is(err, repository.ErrNotFound):
				return NewNotFoundError("one or more products were not found")
			case errors.Is(err, repository.ErrInsufficientStock):
				return NewInsufficientStockError(err.Error())
			default:
				return err
			}
		}

		items := make([]models.OrderItem, 0, len(req.Items))
		var totalCents int64
		for _, itemReq := range req.Items {
			product := snapshots[itemReq.ProductID]
			lineTotal, ok := multiplyInt64Checked(product.PriceCents, int64(itemReq.Quantity))
			if !ok || totalCents > math.MaxInt64-lineTotal {
				if s.transactor == nil {
					_ = s.productRepo.RestoreStockBatch(context.Background(), req.Items)
				}
				return NewValidationError("order total exceeds maximum supported amount")
			}
			totalCents += lineTotal
			items = append(items, models.OrderItem{
				ProductID:      itemReq.ProductID,
				Quantity:       itemReq.Quantity,
				UnitPriceCents: product.PriceCents,
			})
		}

		order := &models.Order{
			ID:               uuid.New(),
			UserID:           userID,
			Items:            items,
			TotalAmountCents: totalCents,
			Status:           models.OrderStatusPending,
			CreatedAt:        time.Now().UTC(),
		}

		if err := s.orderRepo.Create(txCtx, order); err != nil {
			if s.transactor == nil {
				_ = s.productRepo.RestoreStockBatch(context.Background(), req.Items)
			}
			if errors.Is(err, repository.ErrNotFound) {
				return NewNotFoundError("user or product not found")
			}
			return err
		}

		if s.outboxRepo != nil {
			payload, err := json.Marshal(order)
			if err != nil {
				if s.transactor == nil {
					_ = s.productRepo.RestoreStockBatch(context.Background(), req.Items)
				}
				return fmt.Errorf("marshal order created event: %w", err)
			}

			outboxEvent := &models.OutboxEvent{
				ID:            uuid.New(),
				AggregateType: models.OutboxAggregateOrder,
				AggregateID:   order.ID,
				EventType:     models.OutboxEventOrderCreated,
				Payload:       payload,
				CreatedAt:     order.CreatedAt,
			}
			if err := s.outboxRepo.Insert(txCtx, outboxEvent); err != nil {
				if s.transactor == nil {
					_ = s.productRepo.RestoreStockBatch(context.Background(), req.Items)
				}
				return fmt.Errorf("insert outbox event: %w", err)
			}
		}

		createdOrder = order
		return nil
	}

	if s.transactor != nil {
		if err := s.transactor.WithinTransaction(ctx, runUnit); err != nil {
			return nil, err
		}
		return createdOrder, nil
	}

	if err := runUnit(ctx); err != nil {
		return nil, err
	}
	return createdOrder, nil
}

func (s *orderService) GetByID(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	if userID == uuid.Nil {
		return nil, NewUnauthorizedError("authentication required")
	}

	order, err := s.orderRepo.GetByIDAndUser(ctx, id, userID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("order not found")
		}
		return nil, err
	}
	return order, nil
}

func (s *orderService) ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Order, error) {
	if userID == uuid.Nil {
		return nil, NewUnauthorizedError("authentication required")
	}

	if limit <= 0 {
		limit = models.DefaultPageLimit
	}
	if limit > models.MaxPageLimit {
		limit = models.MaxPageLimit
	}
	if offset < 0 {
		offset = 0
	}

	return s.orderRepo.ListByUser(ctx, userID, limit, offset)
}

func (s *orderService) Pay(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	return s.transitionStatus(ctx, id, userID, models.OrderStatusPaid)
}

func (s *orderService) Ship(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	return s.transitionStatus(ctx, id, userID, models.OrderStatusShipped)
}

func (s *orderService) Cancel(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	return s.transitionStatus(ctx, id, userID, models.OrderStatusCancelled)
}

func (s *orderService) transitionStatus(ctx context.Context, id, userID uuid.UUID, targetStatus models.OrderStatus) (*models.Order, error) {
	if userID == uuid.Nil {
		return nil, NewUnauthorizedError("authentication required")
	}

	var updatedOrder *models.Order
	runUnit := func(txCtx context.Context) error {
		order, err := s.orderRepo.GetByIDAndUserForUpdate(txCtx, id, userID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return NewNotFoundError("order not found")
			}
			return err
		}

		previousStatus := order.Status
		eventType, err := ValidateOrderTransition(previousStatus, targetStatus)
		if err != nil {
			return err
		}

		if err := s.orderRepo.UpdateStatus(txCtx, id, userID, previousStatus, targetStatus); err != nil {
			switch {
			case errors.Is(err, repository.ErrNotFound):
				return NewNotFoundError("order not found")
			case errors.Is(err, repository.ErrConflict):
				return NewConflictError("INVALID_ORDER_TRANSITION", fmt.Sprintf("order status changed concurrently from %q", previousStatus))
			default:
				return err
			}
		}

		order.Status = targetStatus

		var restoreItems []models.OrderItemRequest
		if targetStatus == models.OrderStatusCancelled && len(order.Items) > 0 {
			restoreItems = make([]models.OrderItemRequest, 0, len(order.Items))
			for _, item := range order.Items {
				restoreItems = append(restoreItems, models.OrderItemRequest{
					ProductID: item.ProductID,
					Quantity:  item.Quantity,
				})
			}
			if err := s.productRepo.RestoreStockBatch(txCtx, restoreItems); err != nil {
				if s.transactor == nil {
					_ = s.orderRepo.UpdateStatus(context.Background(), id, userID, targetStatus, previousStatus)
				}
				return fmt.Errorf("restore stock on cancel: %w", err)
			}
		}

		if s.outboxRepo != nil {
			lifecyclePayload := models.OrderLifecyclePayload{
				Order:          *order,
				PreviousStatus: previousStatus,
			}
			payload, err := json.Marshal(lifecyclePayload)
			if err != nil {
				if s.transactor == nil {
					if len(restoreItems) > 0 {
						_, _ = s.productRepo.DeductStockBatch(context.Background(), restoreItems)
					}
					_ = s.orderRepo.UpdateStatus(context.Background(), id, userID, targetStatus, previousStatus)
				}
				return fmt.Errorf("marshal %s event: %w", eventType, err)
			}

			outboxEvent := &models.OutboxEvent{
				ID:            uuid.New(),
				AggregateType: models.OutboxAggregateOrder,
				AggregateID:   order.ID,
				EventType:     eventType,
				Payload:       payload,
				CreatedAt:     time.Now().UTC(),
			}
			if err := s.outboxRepo.Insert(txCtx, outboxEvent); err != nil {
				if s.transactor == nil {
					if len(restoreItems) > 0 {
						_, _ = s.productRepo.DeductStockBatch(context.Background(), restoreItems)
					}
					_ = s.orderRepo.UpdateStatus(context.Background(), id, userID, targetStatus, previousStatus)
				}
				return fmt.Errorf("insert outbox event: %w", err)
			}
		}

		updatedOrder = order
		return nil
	}

	if s.transactor != nil {
		if err := s.transactor.WithinTransaction(ctx, runUnit); err != nil {
			return nil, err
		}
		return updatedOrder, nil
	}

	if err := runUnit(ctx); err != nil {
		return nil, err
	}
	return updatedOrder, nil
}

func validateOrderRequest(req models.CreateOrderRequest) error {
	if len(req.Items) == 0 {
		return NewValidationError("order must contain at least one item")
	}
	if len(req.Items) > maxOrderItems {
		return NewValidationError(fmt.Sprintf("order must not exceed %d line items", maxOrderItems))
	}

	seen := make(map[uuid.UUID]struct{}, len(req.Items))
	for _, item := range req.Items {
		if item.ProductID == uuid.Nil {
			return NewValidationError("each order item must have a valid product_id")
		}
		if item.Quantity < 1 || item.Quantity > maxOrderItemQuantity {
			return NewValidationError(fmt.Sprintf("quantity must be between 1 and %d", maxOrderItemQuantity))
		}
		if _, dup := seen[item.ProductID]; dup {
			return NewValidationError(fmt.Sprintf("duplicate product_id %s in order items", item.ProductID))
		}
		seen[item.ProductID] = struct{}{}
	}
	return nil
}

func multiplyInt64Checked(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	res := a * b
	if res/b != a {
		return 0, false
	}
	return res, true
}
