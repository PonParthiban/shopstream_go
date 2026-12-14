package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/handlers"
	"github.com/PonParthiban/shopstream-go/internal/middleware"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/internal/routes"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeedDevUser_GetMeReturns200WhenAuthDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	productRepo := repository.NewInMemoryProductRepository()
	userRepo := repository.NewInMemoryUserRepository()
	orderRepo := repository.NewInMemoryOrderRepository()

	require.NoError(t, seedDevUser(context.Background(), userRepo))
	// Calling seedDevUser again simulates a server restart against persistent PostgreSQL.
	require.NoError(t, seedDevUser(context.Background(), userRepo))

	tokenService := services.NewJWTTokenService("test-jwt-secret-key-at-least-32-characters", time.Hour)
	router := routes.SetupRouter(
		logger,
		tokenService,
		handlers.NewHealthHandler(),
		handlers.NewProductHandler(services.NewProductService(productRepo)),
		handlers.NewUserHandler(services.NewUserService(userRepo, tokenService)),
		handlers.NewOrderHandler(services.NewOrderService(orderRepo, productRepo)),
		handlers.NewInventoryHandler(services.NewInventoryService(productRepo)),
		handlers.NewNotificationHandler(services.NewNotificationService(repository.NewInMemoryNotificationRepository())),
		routes.WithAuthDisabled(true),
	)

	req := httptest.NewRequest(http.MethodGet, "/api/users/me", nil)
	req.Header.Set("Authorization", "Bearer garbage")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)

	var resp struct {
		Success bool        `json:"success"`
		Data    models.User `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.True(t, resp.Success)
	assert.Equal(t, middleware.DevUserID, resp.Data.ID.String())
	assert.Equal(t, "Dev User", resp.Data.Name)
	assert.Equal(t, "dev@local.test", resp.Data.Email)
}
