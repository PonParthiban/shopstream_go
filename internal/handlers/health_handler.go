package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// HealthHandler serves health and root status endpoints.
type HealthHandler struct{}

// NewHealthHandler constructs a HealthHandler.
func NewHealthHandler() *HealthHandler {
	return &HealthHandler{}
}

// Root handles GET / and preserves the initial server greeting inside the standard envelope.
func (h *HealthHandler) Root(c *gin.Context) {
	RespondSuccess(c, http.StatusOK, gin.H{
		"message": "Welcome to ShopStream API",
		"status":  "running",
	})
}

// Health handles GET /health and reports service health.
func (h *HealthHandler) Health(c *gin.Context) {
	RespondSuccess(c, http.StatusOK, gin.H{
		"status":  "ok",
		"message": "ShopStream API is healthy",
	})
}
