package handlers

import (
	"net/http"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
)

// InventoryHandler handles HTTP requests for product inventory endpoints.
type InventoryHandler struct {
	service services.InventoryService
}

// NewInventoryHandler constructs an InventoryHandler with the given InventoryService.
func NewInventoryHandler(service services.InventoryService) *InventoryHandler {
	return &InventoryHandler{service: service}
}

// GetByProductID handles GET /api/inventory/:product_id.
func (h *InventoryHandler) GetByProductID(c *gin.Context) {
	productID, ok := ParseUUIDParam(c, "product_id")
	if !ok {
		return
	}

	status, err := h.service.GetByProductID(c.Request.Context(), productID)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, status)
}

// SetStock handles PATCH /api/inventory/:product_id.
func (h *InventoryHandler) SetStock(c *gin.Context) {
	productID, ok := ParseUUIDParam(c, "product_id")
	if !ok {
		return
	}

	var req models.UpdateInventoryRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid JSON request body")
		return
	}

	status, err := h.service.SetStock(c.Request.Context(), productID, req)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, status)
}
