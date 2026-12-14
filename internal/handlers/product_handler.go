package handlers

import (
	"net/http"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
)

// ProductHandler handles HTTP requests for product resources.
type ProductHandler struct {
	service services.ProductService
}

// NewProductHandler constructs a ProductHandler with the given ProductService.
func NewProductHandler(service services.ProductService) *ProductHandler {
	return &ProductHandler{service: service}
}

// List handles GET /api/products.
func (h *ProductHandler) List(c *gin.Context) {
	pagination, ok := ParsePagination(c)
	if !ok {
		return
	}

	products, err := h.service.List(c.Request.Context(), pagination.Limit, pagination.Offset)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, products)
}

// GetByID handles GET /api/products/:id.
func (h *ProductHandler) GetByID(c *gin.Context) {
	id, ok := ParseUUIDParam(c, "id")
	if !ok {
		return
	}

	product, err := h.service.GetByID(c.Request.Context(), id)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, product)
}

// Create handles POST /api/products.
func (h *ProductHandler) Create(c *gin.Context) {
	var req models.CreateProductRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid JSON request body")
		return
	}

	product, err := h.service.Create(c.Request.Context(), req)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusCreated, product)
}

// Update handles PUT /api/products/:id.
func (h *ProductHandler) Update(c *gin.Context) {
	id, ok := ParseUUIDParam(c, "id")
	if !ok {
		return
	}

	var req models.UpdateProductRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid JSON request body")
		return
	}

	product, err := h.service.Update(c.Request.Context(), id, req)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, product)
}

// Delete handles DELETE /api/products/:id.
func (h *ProductHandler) Delete(c *gin.Context) {
	id, ok := ParseUUIDParam(c, "id")
	if !ok {
		return
	}

	if err := h.service.Delete(c.Request.Context(), id); err != nil {
		HandleError(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}
