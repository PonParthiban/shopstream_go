package handlers

import (
	"net/http"

	"github.com/PonParthiban/shopstream-go/internal/middleware"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
)

// NotificationHandler handles HTTP requests for customer notification endpoints.
type NotificationHandler struct {
	service services.NotificationService
}

// NewNotificationHandler constructs a NotificationHandler with the given NotificationService.
func NewNotificationHandler(service services.NotificationService) *NotificationHandler {
	return &NotificationHandler{service: service}
}

// List handles GET /api/notifications for the authenticated user.
func (h *NotificationHandler) List(c *gin.Context) {
	userID, ok := middleware.UserIDFromContext(c)
	if !ok {
		RespondError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	pagination, ok := ParsePagination(c)
	if !ok {
		return
	}

	notifications, err := h.service.ListByUser(c.Request.Context(), userID, pagination.Limit, pagination.Offset)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, notifications)
}
