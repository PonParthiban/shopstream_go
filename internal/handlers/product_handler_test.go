package handlers_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/handlers"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/internal/routes"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testHandlerJWTSecret = "handler-test-jwt-secret-key-at-least-32-chars"

func setupTestRouter() (*gin.Engine, services.TokenService) {
	gin.SetMode(gin.TestMode)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	productRepo := repository.NewInMemoryProductRepository()
	userRepo := repository.NewInMemoryUserRepository()
	orderRepo := repository.NewInMemoryOrderRepository()
	notificationRepo := repository.NewInMemoryNotificationRepository()

	tokenService := services.NewJWTTokenService(testHandlerJWTSecret, time.Hour)
	productService := services.NewProductService(productRepo)
	userService := services.NewUserService(userRepo, tokenService)
	orderService := services.NewOrderService(orderRepo, productRepo)
	inventoryService := services.NewInventoryService(productRepo)
	notificationService := services.NewNotificationService(notificationRepo)

	healthHandler := handlers.NewHealthHandler()
	productHandler := handlers.NewProductHandler(productService)
	userHandler := handlers.NewUserHandler(userService)
	orderHandler := handlers.NewOrderHandler(orderService)
	inventoryHandler := handlers.NewInventoryHandler(inventoryService)
	notificationHandler := handlers.NewNotificationHandler(notificationService)

	router := routes.SetupRouter(logger, tokenService, healthHandler, productHandler, userHandler, orderHandler, inventoryHandler, notificationHandler)
	return router, tokenService
}

func issueTestToken(t *testing.T, tokenSvc services.TokenService) string {
	t.Helper()
	tok, _, err := tokenSvc.GenerateToken(uuid.New())
	require.NoError(t, err)
	return tok
}

func TestHealthAndFallbackRoutes(t *testing.T) {
	router, _ := setupTestRouter()

	t.Run("GET /health", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		var resp map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		assert.Equal(t, true, resp["success"])
		data := resp["data"].(map[string]any)
		assert.Equal(t, "ok", data["status"])
	})

	t.Run("GET /", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		var resp map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		assert.Equal(t, true, resp["success"])
	})

	t.Run("404 unknown route uses JSON envelope", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/does-not-exist", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusNotFound, rec.Code)
		var errResp models.ErrorResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
		assert.False(t, errResp.Success)
		assert.Equal(t, "NOT_FOUND", errResp.Error.Code)
	})

	t.Run("405 method not allowed uses JSON envelope", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/health", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
		var errResp models.ErrorResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
		assert.False(t, errResp.Success)
		assert.Equal(t, "METHOD_NOT_ALLOWED", errResp.Error.Code)
	})
}

func TestProductEndpoints_FullFlowAndErrors(t *testing.T) {
	router, tokenSvc := setupTestRouter()
	token := issueTestToken(t, tokenSvc)

	// 1. Public GET /api/products empty list returns [] inside data
	req := httptest.NewRequest(http.MethodGet, "/api/products", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"success":true,"data":[]}`, rec.Body.String())

	// Protected mutations reject unauthenticated requests
	unauthReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(`{"name":"X","price_cents":100,"stock":1,"category":"C"}`))
	unauthReq.Header.Set("Content-Type", "application/json")
	unauthRec := httptest.NewRecorder()
	router.ServeHTTP(unauthRec, unauthReq)
	assert.Equal(t, http.StatusUnauthorized, unauthRec.Code)

	// 2. Create two products (authenticated)
	createPayloads := []string{
		`{"name":"Laptop","description":"14 inch","price_cents":129900,"stock":10,"category":"Computers"}`,
		`{"name":"Mouse","description":"Wireless","price_cents":2999,"stock":50,"category":"Peripherals"}`,
	}
	createdIDs := make([]string, 0, 2)
	for _, payload := range createPayloads {
		cReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(payload))
		cReq.Header.Set("Content-Type", "application/json")
		cReq.Header.Set("Authorization", "Bearer "+token)
		cRec := httptest.NewRecorder()
		router.ServeHTTP(cRec, cReq)
		require.Equal(t, http.StatusCreated, cRec.Code)

		var env struct {
			Success bool           `json:"success"`
			Data    models.Product `json:"data"`
		}
		require.NoError(t, json.Unmarshal(cRec.Body.Bytes(), &env))
		assert.True(t, env.Success)
		assert.NotEqual(t, uuid.Nil, env.Data.ID)
		createdIDs = append(createdIDs, env.Data.ID.String())
	}

	// 3. List with pagination (public)
	listReq := httptest.NewRequest(http.MethodGet, "/api/products?limit=1&offset=1", nil)
	listRec := httptest.NewRecorder()
	router.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code)
	var listEnv struct {
		Success bool             `json:"success"`
		Data    []models.Product `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listEnv))
	require.Len(t, listEnv.Data, 1)
	assert.Equal(t, "Mouse", listEnv.Data[0].Name)

	// 4. Get by ID (public)
	getReq := httptest.NewRequest(http.MethodGet, "/api/products/"+createdIDs[0], nil)
	getRec := httptest.NewRecorder()
	router.ServeHTTP(getRec, getReq)
	require.Equal(t, http.StatusOK, getRec.Code)

	// 5. Update product (authenticated)
	updateBody := `{"name":"Laptop Pro","description":"16 inch","price_cents":199900,"stock":5,"category":"Computers"}`
	putReq := httptest.NewRequest(http.MethodPut, "/api/products/"+createdIDs[0], bytes.NewBufferString(updateBody))
	putReq.Header.Set("Content-Type", "application/json")
	putReq.Header.Set("Authorization", "Bearer "+token)
	putRec := httptest.NewRecorder()
	router.ServeHTTP(putRec, putReq)
	require.Equal(t, http.StatusOK, putRec.Code)
	var putEnv struct {
		Success bool           `json:"success"`
		Data    models.Product `json:"data"`
	}
	require.NoError(t, json.Unmarshal(putRec.Body.Bytes(), &putEnv))
	assert.Equal(t, "Laptop Pro", putEnv.Data.Name)
	assert.Equal(t, int64(199900), putEnv.Data.PriceCents)

	// 6. Delete product -> 204, then GET -> 404
	delReq := httptest.NewRequest(http.MethodDelete, "/api/products/"+createdIDs[0], nil)
	delReq.Header.Set("Authorization", "Bearer "+token)
	delRec := httptest.NewRecorder()
	router.ServeHTTP(delRec, delReq)
	assert.Equal(t, http.StatusNoContent, delRec.Code)
	assert.Empty(t, delRec.Body.String())

	getMissingReq := httptest.NewRequest(http.MethodGet, "/api/products/"+createdIDs[0], nil)
	getMissingRec := httptest.NewRecorder()
	router.ServeHTTP(getMissingRec, getMissingReq)
	assert.Equal(t, http.StatusNotFound, getMissingRec.Code)

	// 7. Error status checks
	t.Run("bad JSON returns 400", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(`{invalid`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		assert.Equal(t, http.StatusBadRequest, w.Code)
	})

	t.Run("validation failure returns 422", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(`{"name":"Bad","price_cents":-10,"stock":1,"category":"Misc"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
	})

	t.Run("invalid UUID returns 400", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/products/not-a-uuid", nil)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		assert.Equal(t, http.StatusBadRequest, w.Code)
	})

	t.Run("invalid pagination returns 400", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/products?limit=0", nil)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		assert.Equal(t, http.StatusBadRequest, w.Code)
	})
}
