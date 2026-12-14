package handlers

import (
	"context"
	"net/http"

	"github.com/PonParthiban/shopstream-go/internal/middleware"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// OrderHandler handles HTTP requests for customer orders.
type OrderHandler struct {
	service services.OrderService
}

// NewOrderHandler constructs an OrderHandler with the given OrderService.
func NewOrderHandler(service services.OrderService) *OrderHandler {
	return &OrderHandler{service: service}
}

// Create handles POST /api/orders.
func (h *OrderHandler) Create(c *gin.Context) {
	userID, ok := middleware.UserIDFromContext(c)
	if !ok {
		RespondError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	var req models.CreateOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid JSON request body")
		return
	}

	order, err := h.service.Create(c.Request.Context(), userID, req)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusCreated, order)
}

// List handles GET /api/orders for the authenticated user.
func (h *OrderHandler) List(c *gin.Context) {
	userID, ok := middleware.UserIDFromContext(c)
	if !ok {
		RespondError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	pagination, ok := ParsePagination(c)
	if !ok {
		return
	}

	orders, err := h.service.ListByUser(c.Request.Context(), userID, pagination.Limit, pagination.Offset)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, orders)
}

// GetByID handles GET /api/orders/:id for the authenticated user.
func (h *OrderHandler) GetByID(c *gin.Context) {
	userID, ok := middleware.UserIDFromContext(c)
	if !ok {
		RespondError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	orderID, ok := ParseUUIDParam(c, "id")
	if !ok {
		return
	}

	order, err := h.service.GetByID(c.Request.Context(), orderID, userID)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, order)
}

// Pay handles POST /api/orders/:id/pay.
func (h *OrderHandler) Pay(c *gin.Context) {
	h.transition(c, h.service.Pay)
}

// Ship handles POST /api/orders/:id/ship.
func (h *OrderHandler) Ship(c *gin.Context) {
	h.transition(c, h.service.Ship)
}

// Cancel handles POST /api/orders/:id/cancel.
func (h *OrderHandler) Cancel(c *gin.Context) {
	h.transition(c, h.service.Cancel)
}

func (h *OrderHandler) transition(
	c *gin.Context,
	fn func(context.Context, uuid.UUID, uuid.UUID) (*models.Order, error),
) {
	userID, ok := middleware.UserIDFromContext(c)
	if !ok {
		RespondError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	orderID, ok := ParseUUIDParam(c, "id")
	if !ok {
		return
	}

	order, err := fn(c.Request.Context(), orderID, userID)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, order)
}
