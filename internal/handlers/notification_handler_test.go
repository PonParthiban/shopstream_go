package handlers_test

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
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/internal/routes"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNotificationEndpoint_AuthIsolationAndPagination(t *testing.T) {
	gin.SetMode(gin.TestMode)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	productRepo := repository.NewInMemoryProductRepository()
	userRepo := repository.NewInMemoryUserRepository()
	orderRepo := repository.NewInMemoryOrderRepository()
	notifRepo := repository.NewInMemoryNotificationRepository()

	tokenService := services.NewJWTTokenService(testHandlerJWTSecret, time.Hour)
	router := routes.SetupRouter(
		logger,
		tokenService,
		handlers.NewHealthHandler(),
		handlers.NewProductHandler(services.NewProductService(productRepo)),
		handlers.NewUserHandler(services.NewUserService(userRepo, tokenService)),
		handlers.NewOrderHandler(services.NewOrderService(orderRepo, productRepo)),
		handlers.NewInventoryHandler(services.NewInventoryService(productRepo)),
		handlers.NewNotificationHandler(services.NewNotificationService(notifRepo)),
	)

	userA := uuid.New()
	userB := uuid.New()
	tokenA, _, err := tokenService.GenerateToken(userA)
	require.NoError(t, err)
	tokenB, _, err := tokenService.GenerateToken(userB)
	require.NoError(t, err)

	// Unauthenticated request returns 401
	unauthReq := httptest.NewRequest(http.MethodGet, "/api/notifications", nil)
	unauthRec := httptest.NewRecorder()
	router.ServeHTTP(unauthRec, unauthReq)
	assert.Equal(t, http.StatusUnauthorized, unauthRec.Code)

	// User A with no notifications receives empty array []
	emptyReq := httptest.NewRequest(http.MethodGet, "/api/notifications", nil)
	emptyReq.Header.Set("Authorization", "Bearer "+tokenA)
	emptyRec := httptest.NewRecorder()
	router.ServeHTTP(emptyRec, emptyReq)
	require.Equal(t, http.StatusOK, emptyRec.Code)
	assert.JSONEq(t, `{"success":true,"data":[]}`, emptyRec.Body.String())

	// Seed notifications for userA and userB
	ctx := context.Background()
	now := time.Now().UTC()
	n1 := &models.Notification{
		ID:      uuid.New(),
		OrderID: uuid.New(),
		UserID:  userA,
		Channel: models.NotificationChannelEmail,
		Status:  models.NotificationStatusSent,
		Message: "Order 1 confirmed",
		SentAt:  now,
	}
	n2 := &models.Notification{
		ID:      uuid.New(),
		OrderID: uuid.New(),
		UserID:  userA,
		Channel: models.NotificationChannelEmail,
		Status:  models.NotificationStatusSent,
		Message: "Order 2 confirmed",
		SentAt:  now.Add(time.Second),
	}
	nB := &models.Notification{
		ID:      uuid.New(),
		OrderID: uuid.New(),
		UserID:  userB,
		Channel: models.NotificationChannelEmail,
		Status:  models.NotificationStatusSent,
		Message: "User B notification",
		SentAt:  now.Add(2 * time.Second),
	}
	require.NoError(t, notifRepo.Create(ctx, n1))
	require.NoError(t, notifRepo.Create(ctx, n2))
	require.NoError(t, notifRepo.Create(ctx, nB))

	// User A lists with pagination limit=1&offset=1 -> gets older n1, never userB's notification
	listReq := httptest.NewRequest(http.MethodGet, "/api/notifications?limit=1&offset=1", nil)
	listReq.Header.Set("Authorization", "Bearer "+tokenA)
	listRec := httptest.NewRecorder()
	router.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code)

	var listEnv struct {
		Success bool                  `json:"success"`
		Data    []models.Notification `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listEnv))
	assert.True(t, listEnv.Success)
	require.Len(t, listEnv.Data, 1)
	assert.Equal(t, n1.ID, listEnv.Data[0].ID)

	// User B sees only nB
	listBReq := httptest.NewRequest(http.MethodGet, "/api/notifications", nil)
	listBReq.Header.Set("Authorization", "Bearer "+tokenB)
	listBRec := httptest.NewRecorder()
	router.ServeHTTP(listBRec, listBReq)
	require.Equal(t, http.StatusOK, listBRec.Code)
	var listBEnv struct {
		Data []models.Notification `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listBRec.Body.Bytes(), &listBEnv))
	require.Len(t, listBEnv.Data, 1)
	assert.Equal(t, nB.ID, listBEnv.Data[0].ID)

	// Invalid pagination returns 400
	badPageReq := httptest.NewRequest(http.MethodGet, "/api/notifications?limit=0", nil)
	badPageReq.Header.Set("Authorization", "Bearer "+tokenA)
	badPageRec := httptest.NewRecorder()
	router.ServeHTTP(badPageRec, badPageReq)
	assert.Equal(t, http.StatusBadRequest, badPageRec.Code)
}
