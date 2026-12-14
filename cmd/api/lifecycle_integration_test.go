package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/handlers"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/outbox"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/internal/routes"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/PonParthiban/shopstream-go/migrations"
	"github.com/gin-gonic/gin"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/crypto/bcrypt"
)

const (
	defaultE2EDBURL   = "postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"
	defaultE2EBrokers = "localhost:19092"
)

func setupE2EDeps(t *testing.T) (*pgxpool.Pool, []string) {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping E2E Postgres/Redpanda integration test; set INTEGRATION_TESTS=true to run")
	}

	dbURL := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dbURL == "" {
		dbURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	}
	if dbURL == "" {
		dbURL = defaultE2EDBURL
	}

	sourceDriver, err := iofs.New(migrations.FS, ".")
	require.NoError(t, err)

	migrateURL := strings.Replace(strings.Replace(dbURL, "postgresql://", "pgx5://", 1), "postgres://", "pgx5://", 1)
	m, err := migrate.NewWithSourceInstance("iofs", sourceDriver, migrateURL)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = m.Close() })
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		require.NoError(t, err)
	}

	ctx := context.Background()
	pool, err := repository.NewPGXPool(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, "TRUNCATE TABLE notifications, processed_events, outbox_events, order_items, orders, products, users CASCADE")
	require.NoError(t, err)

	brokersRaw := strings.TrimSpace(os.Getenv("REDPANDA_BROKERS"))
	if brokersRaw == "" {
		brokersRaw = defaultE2EBrokers
	}
	brokers := strings.Split(brokersRaw, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	return pool, brokers
}

func TestOrderLifecycle_CreatePayShip_PublishesAllEventsToRedpanda_Integration(t *testing.T) {
	pool, brokers := setupE2EDeps(t)
	ctx := context.Background()

	gin.SetMode(gin.TestMode)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	productRepo := repository.NewPostgresProductRepository(pool)
	userRepo := repository.NewPostgresUserRepository(pool)
	orderRepo := repository.NewPostgresOrderRepository(pool)
	outboxRepo := repository.NewPostgresOutboxRepository(pool)
	notifRepo := repository.NewPostgresNotificationRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)

	tokenService := services.NewJWTTokenService("e2e-integration-secret-at-least-32-chars", time.Hour)
	productService := services.NewProductService(productRepo)
	userService := services.NewUserService(userRepo, tokenService)
	orderService := services.NewOrderService(
		orderRepo,
		productRepo,
		services.WithOrderTransactor(txManager),
		services.WithOrderOutbox(outboxRepo),
	)
	inventoryService := services.NewInventoryService(productRepo)
	notifService := services.NewNotificationService(notifRepo)

	router := routes.SetupRouter(
		logger,
		tokenService,
		handlers.NewHealthHandler(),
		handlers.NewProductHandler(productService),
		handlers.NewUserHandler(userService),
		handlers.NewOrderHandler(orderService),
		handlers.NewInventoryHandler(inventoryService),
		handlers.NewNotificationHandler(notifService),
	)

	// 1. Register & login user
	hash, err := bcrypt.GenerateFromPassword([]byte("strongpassword123"), bcrypt.MinCost)
	require.NoError(t, err)
	user, err := userService.Register(ctx, models.RegisterUserRequest{
		Name:     "Lifecycle User",
		Email:    "lifecycle@example.com",
		Password: "strongpassword123",
	})
	require.NoError(t, err)
	_ = hash
	token, _, err := tokenService.GenerateToken(user.ID)
	require.NoError(t, err)

	// 2. Create product
	prodReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(
		`{"name":"E2E Headphones","price_cents":15000,"stock":5,"category":"Audio"}`,
	))
	prodReq.Header.Set("Content-Type", "application/json")
	prodReq.Header.Set("Authorization", "Bearer "+token)
	prodRec := httptest.NewRecorder()
	router.ServeHTTP(prodRec, prodReq)
	require.Equal(t, http.StatusCreated, prodRec.Code)
	var prodEnv struct {
		Data models.Product `json:"data"`
	}
	require.NoError(t, json.Unmarshal(prodRec.Body.Bytes(), &prodEnv))

	// 3. Create order -> Pay -> Ship via HTTP API
	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(
		fmt.Sprintf(`{"items":[{"product_id":"%s","quantity":2}]}`, prodEnv.Data.ID),
	))
	createReq.Header.Set("Content-Type", "application/json")
	createReq.Header.Set("Authorization", "Bearer "+token)
	createRec := httptest.NewRecorder()
	router.ServeHTTP(createRec, createReq)
	require.Equal(t, http.StatusCreated, createRec.Code)
	var orderEnv struct {
		Data models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &orderEnv))
	orderID := orderEnv.Data.ID

	payReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/orders/%s/pay", orderID), nil)
	payReq.Header.Set("Authorization", "Bearer "+token)
	payRec := httptest.NewRecorder()
	router.ServeHTTP(payRec, payReq)
	require.Equal(t, http.StatusOK, payRec.Code)

	shipReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/orders/%s/ship", orderID), nil)
	shipReq.Header.Set("Authorization", "Bearer "+token)
	shipRec := httptest.NewRecorder()
	router.ServeHTTP(shipRec, shipReq)
	require.Equal(t, http.StatusOK, shipRec.Code)

	// 4. Relay worker publishes all 3 outbox events to Redpanda
	pub, err := outbox.NewKafkaPublisher(brokers)
	require.NoError(t, err)
	defer pub.Close()
	require.NoError(t, pub.Ping(ctx))
	require.NoError(t, pub.EnsureTopic(ctx, outbox.TopicOrdersCreated))

	relay := outbox.NewRelayWorker(outboxRepo, pub, logger, 100*time.Millisecond)
	require.NoError(t, relay.PollOnce(ctx))

	// 5. Consume all 3 events for orderID from Redpanda and verify order, partition, event_type, and payload
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(outbox.TopicOrdersCreated),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer consumer.Close()

	consumeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var matched []*kgo.Record
	for len(matched) < 3 {
		fetches := consumer.PollFetches(consumeCtx)
		require.NoError(t, fetches.Err())
		fetches.EachRecord(func(rec *kgo.Record) {
			if string(rec.Key) == orderID.String() {
				matched = append(matched, rec)
			}
		})
	}

	require.Len(t, matched, 3)
	partition := matched[0].Partition

	wantEventTypes := []string{
		models.OutboxEventOrderCreated,
		models.OutboxEventOrderPaid,
		models.OutboxEventOrderShipped,
	}
	wantStatuses := []models.OrderStatus{
		models.OrderStatusPending,
		models.OrderStatusPaid,
		models.OrderStatusShipped,
	}
	wantPrevStatuses := []models.OrderStatus{
		"",
		models.OrderStatusPending,
		models.OrderStatusPaid,
	}

	for i, rec := range matched {
		assert.Equal(t, partition, rec.Partition)

		var gotEventType string
		for _, h := range rec.Headers {
			if h.Key == "event_type" {
				gotEventType = string(h.Value)
			}
		}
		assert.Equal(t, wantEventTypes[i], gotEventType)

		var payload models.OrderLifecyclePayload
		require.NoError(t, json.Unmarshal(rec.Value, &payload))
		assert.Equal(t, orderID, payload.ID)
		assert.Equal(t, wantStatuses[i], payload.Status)
		assert.Equal(t, wantPrevStatuses[i], payload.PreviousStatus)
		assert.Equal(t, int64(30000), payload.TotalAmountCents)
	}
}
