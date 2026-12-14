package handlers

import (
	"net/http"

	"github.com/PonParthiban/shopstream-go/internal/middleware"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
)

// UserHandler handles HTTP requests for user registration, login, and profile retrieval.
type UserHandler struct {
	service services.UserService
}

// NewUserHandler constructs a UserHandler with the given UserService.
func NewUserHandler(service services.UserService) *UserHandler {
	return &UserHandler{service: service}
}

// Register handles POST /api/users/register.
func (h *UserHandler) Register(c *gin.Context) {
	var req models.RegisterUserRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid JSON request body")
		return
	}

	user, err := h.service.Register(c.Request.Context(), req)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusCreated, user)
}

// Login handles POST /api/users/login.
func (h *UserHandler) Login(c *gin.Context) {
	var req models.LoginRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid JSON request body")
		return
	}

	resp, err := h.service.Login(c.Request.Context(), req)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, resp)
}

// Me handles GET /api/users/me.
func (h *UserHandler) Me(c *gin.Context) {
	userID, ok := middleware.UserIDFromContext(c)
	if !ok {
		RespondError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	user, err := h.service.GetByID(c.Request.Context(), userID)
	if err != nil {
		HandleError(c, err)
		return
	}

	RespondSuccess(c, http.StatusOK, user)
}
