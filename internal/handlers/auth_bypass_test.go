package handlers_test

import (
	"bytes"
	"encoding/json"
	"fmt"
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

func TestProtectedRoutes_SucceedWithoutHeaderWhenAuthDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	productRepo := repository.NewInMemoryProductRepository()
	userRepo := repository.NewInMemoryUserRepository()
	orderRepo := repository.NewInMemoryOrderRepository()

	tokenService := services.NewJWTTokenService(testHandlerJWTSecret, time.Hour)
	productService := services.NewProductService(productRepo)
	userService := services.NewUserService(userRepo, tokenService)
	orderService := services.NewOrderService(orderRepo, productRepo)
	inventoryService := services.NewInventoryService(productRepo)

	router := routes.SetupRouter(
		logger,
		tokenService,
		handlers.NewHealthHandler(),
		handlers.NewProductHandler(productService),
		handlers.NewUserHandler(userService),
		handlers.NewOrderHandler(orderService),
		handlers.NewInventoryHandler(inventoryService),
		handlers.NewNotificationHandler(services.NewNotificationService(repository.NewInMemoryNotificationRepository())),
		routes.WithAuthDisabled(true),
	)

	// Create product without Authorization header
	prodReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(
		`{"name":"Dev Keyboard","price_cents":5000,"stock":10,"category":"Peripherals"}`,
	))
	prodReq.Header.Set("Content-Type", "application/json")
	prodRec := httptest.NewRecorder()
	router.ServeHTTP(prodRec, prodReq)
	require.Equal(t, http.StatusCreated, prodRec.Code)

	var prodEnv struct {
		Data models.Product `json:"data"`
	}
	require.NoError(t, json.Unmarshal(prodRec.Body.Bytes(), &prodEnv))

	// Create order without Authorization header; order is attributed to DevUserID
	orderReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(
		fmt.Sprintf(`{"items":[{"product_id":"%s","quantity":2}]}`, prodEnv.Data.ID),
	))
	orderReq.Header.Set("Content-Type", "application/json")
	orderRec := httptest.NewRecorder()
	router.ServeHTTP(orderRec, orderReq)
	require.Equal(t, http.StatusCreated, orderRec.Code)

	var orderEnv struct {
		Data models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(orderRec.Body.Bytes(), &orderEnv))
	assert.Equal(t, middleware.DevUserID, orderEnv.Data.UserID.String())

	// List orders without Authorization header returns the dummy dev user's order
	listReq := httptest.NewRequest(http.MethodGet, "/api/orders", nil)
	listRec := httptest.NewRecorder()
	router.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code)

	var listEnv struct {
		Data []models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listEnv))
	require.Len(t, listEnv.Data, 1)
	assert.Equal(t, orderEnv.Data.ID, listEnv.Data[0].ID)
}
