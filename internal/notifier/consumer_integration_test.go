package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/migrations"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultNotifierTestDBURL   = "postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"
	defaultNotifierTestBrokers = "localhost:19092"
)

func setupNotifierIntegration(t *testing.T) (*pgxpool.Pool, []string) {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping notifier Redpanda/Postgres integration test; set INTEGRATION_TESTS=true to run")
	}

	dbURL := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dbURL == "" {
		dbURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	}
	if dbURL == "" {
		dbURL = defaultNotifierTestDBURL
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
		brokersRaw = defaultNotifierTestBrokers
	}
	brokers := strings.Split(brokersRaw, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	return pool, brokers
}

func seedOrderInPostgres(t *testing.T, pool *pgxpool.Pool) models.Order {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)

	userRepo := repository.NewPostgresUserRepository(pool)
	productRepo := repository.NewPostgresProductRepository(pool)
	orderRepo := repository.NewPostgresOrderRepository(pool)

	user := &models.User{
		ID:           uuid.New(),
		Name:         "Notifier Integration User",
		Email:        fmt.Sprintf("notifier-%s@example.com", uuid.NewString()[:8]),
		PasswordHash: "hash",
		CreatedAt:    now,
	}
	require.NoError(t, userRepo.Create(ctx, user))

	product := &models.Product{
		ID:          uuid.New(),
		Name:        "Integration Product",
		Description: "Desc",
		PriceCents:  3500,
		Stock:       10,
		Category:    "Test",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	require.NoError(t, productRepo.Create(ctx, product))

	order := models.Order{
		ID:     uuid.New(),
		UserID: user.ID,
		Items: []models.OrderItem{
			{ProductID: product.ID, Quantity: 2, UnitPriceCents: 3500},
		},
		TotalAmountCents: 7000,
		Status:           models.OrderStatusPending,
		CreatedAt:        now,
	}
	require.NoError(t, orderRepo.Create(ctx, &order))
	return order
}

func createTempTopicAndPublishWithType(t *testing.T, brokers []string, topic string, eventID uuid.UUID, eventType string, order models.Order, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	defer client.Close()

	admin := kadm.NewClient(client)
	resp, err := admin.CreateTopics(ctx, 1, 1, nil, topic)
	require.NoError(t, err)
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			require.NoError(t, r.Err)
		}
	}

	payload, err := json.Marshal(order)
	require.NoError(t, err)

	for i := 0; i < count; i++ {
		rec := &kgo.Record{
			Topic: topic,
			Key:   []byte(order.ID.String()),
			Value: payload,
			Headers: []kgo.RecordHeader{
				{Key: "event_id", Value: []byte(eventID.String())},
				{Key: "event_type", Value: []byte(eventType)},
				{Key: "aggregate_type", Value: []byte(models.OutboxAggregateOrder)},
			},
		}
		require.NoError(t, client.ProduceSync(ctx, rec).FirstErr())
	}
}

func createTempTopicAndPublish(t *testing.T, brokers []string, topic string, eventID uuid.UUID, order models.Order, count int) {
	createTempTopicAndPublishWithType(t, brokers, topic, eventID, models.OutboxEventOrderCreated, order, count)
}

func consumeUntilProcessed(t *testing.T, consumer *Consumer, targetCount int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	total := 0
	for total < targetCount {
		n, err := consumer.PollAndProcessOnce(ctx)
		require.NoError(t, err)
		total += n
	}
}

func TestConsumer_EndToEndDedupAndCrashRecovery_Integration(t *testing.T) {
	pool, brokers := setupNotifierIntegration(t)
	ctx := context.Background()

	dedupRepo := NewPostgresDedupRepository(pool)
	notifRepo := repository.NewPostgresNotificationRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)

	t.Run("happy path persists notification and processed_events atomically", func(t *testing.T) {
		order := seedOrderInPostgres(t, pool)
		eventID := uuid.New()
		topic := "shopstream.orders.created.it." + uuid.NewString()[:8]
		group := "shopstream-notifications-it-" + uuid.NewString()[:8]

		createTempTopicAndPublish(t, brokers, topic, eventID, order, 1)

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
		handler := NewOrderEventHandler(dedupRepo, notifRepo, txManager, NewLogNotifier(logger), logger)

		consumer, err := NewConsumer(brokers, group, topic, handler, logger)
		require.NoError(t, err)
		defer consumer.Close()

		consumeUntilProcessed(t, consumer, 1)

		notifs, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
		require.NoError(t, err)
		require.Len(t, notifs, 1)
		assert.Equal(t, order.ID, notifs[0].OrderID)
		assert.Equal(t, order.UserID, notifs[0].UserID)
		assert.Equal(t, models.NotificationStatusSent, notifs[0].Status)
		assert.Equal(t, models.NotificationChannelEmail, notifs[0].Channel)

		var dedupCount int
		require.NoError(t, pool.QueryRow(ctx, "SELECT COUNT(*) FROM processed_events WHERE event_id = $1", eventID).Scan(&dedupCount))
		assert.Equal(t, 1, dedupCount)
	})

	t.Run("duplicate event_id delivered twice persists only one notification", func(t *testing.T) {
		order := seedOrderInPostgres(t, pool)
		eventID := uuid.New()
		topic := "shopstream.orders.created.it." + uuid.NewString()[:8]
		group := "shopstream-notifications-it-" + uuid.NewString()[:8]

		createTempTopicAndPublish(t, brokers, topic, eventID, order, 2)

		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		handler := NewOrderEventHandler(dedupRepo, notifRepo, txManager, NewLogNotifier(logger), logger)

		consumer, err := NewConsumer(brokers, group, topic, handler, logger)
		require.NoError(t, err)
		defer consumer.Close()

		consumeUntilProcessed(t, consumer, 2)

		notifs, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
		require.NoError(t, err)
		require.Len(t, notifs, 1, "duplicate Kafka delivery must not create duplicate notifications")
	})

	t.Run("crash after DB commit before offset commit recovers without double-inserting", func(t *testing.T) {
		order := seedOrderInPostgres(t, pool)
		eventID := uuid.New()
		topic := "shopstream.orders.created.it." + uuid.NewString()[:8]
		group := "shopstream-notifications-it-" + uuid.NewString()[:8]

		createTempTopicAndPublish(t, brokers, topic, eventID, order, 1)

		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		handler := NewOrderEventHandler(dedupRepo, notifRepo, txManager, NewLogNotifier(logger), logger)

		// Consumer 1 processes the message into Postgres, then closes WITHOUT committing offsets (simulated crash).
		rawConsumer1, err := kgo.NewClient(
			kgo.SeedBrokers(brokers...),
			kgo.ConsumerGroup(group),
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.DisableAutoCommit(),
		)
		require.NoError(t, err)

		pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		var processed bool
		for !processed {
			fetches := rawConsumer1.PollFetches(pollCtx)
			require.NoError(t, fetches.Err())
			fetches.EachRecord(func(rec *kgo.Record) {
				hdrs := make(map[string]string, len(rec.Headers))
				for _, h := range rec.Headers {
					hdrs[h.Key] = string(h.Value)
				}
				require.NoError(t, handler.Handle(ctx, hdrs, rec.Value))
				processed = true
			})
		}
		cancel()
		rawConsumer1.Close() // Crash before CommitRecords!

		// Consumer 2 restarts in the same group; Kafka redelivers the uncommitted message.
		consumer2, err := NewConsumer(brokers, group, topic, handler, logger)
		require.NoError(t, err)
		defer consumer2.Close()

		consumeUntilProcessed(t, consumer2, 1)

		notifs, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
		require.NoError(t, err)
		require.Len(t, notifs, 1, "restarted consumer must deduplicate redelivered message")
	})

	t.Run("notification insert failure rolls back processed_events dedup row", func(t *testing.T) {
		// Non-existent order_id triggers FK violation on notifications.order_id -> must roll back processed_events.
		missingOrder := models.Order{
			ID:               uuid.New(),
			UserID:           uuid.New(),
			TotalAmountCents: 1000,
		}
		payload, err := json.Marshal(missingOrder)
		require.NoError(t, err)

		eventID := uuid.New()
		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		handler := NewOrderEventHandler(dedupRepo, notifRepo, txManager, NewLogNotifier(logger), logger)

		err = handler.Handle(ctx, map[string]string{"event_id": eventID.String()}, payload)
		require.Error(t, err)

		var dedupCount int
		require.NoError(t, pool.QueryRow(ctx, "SELECT COUNT(*) FROM processed_events WHERE event_id = $1", eventID).Scan(&dedupCount))
		assert.Equal(t, 0, dedupCount, "processed_events must roll back when notification insert fails")
	})

	t.Run("OrderPaid and OrderShipped events branch to distinct notification messages", func(t *testing.T) {
		order := seedOrderInPostgres(t, pool)
		topic := "shopstream.orders.created.it." + uuid.NewString()[:8]
		group := "shopstream-notifications-it-" + uuid.NewString()[:8]

		paidOrder := order
		paidOrder.Status = models.OrderStatusPaid
		createTempTopicAndPublishWithType(t, brokers, topic, uuid.New(), models.OutboxEventOrderPaid, paidOrder, 1)

		shippedOrder := order
		shippedOrder.Status = models.OrderStatusShipped
		createTempTopicAndPublishWithType(t, brokers, topic, uuid.New(), models.OutboxEventOrderShipped, shippedOrder, 1)

		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		handler := NewOrderEventHandler(dedupRepo, notifRepo, txManager, NewLogNotifier(logger), logger)
		consumer, err := NewConsumer(brokers, group, topic, handler, logger)
		require.NoError(t, err)
		defer consumer.Close()

		consumeUntilProcessed(t, consumer, 2)

		notifs, err := notifRepo.ListByUser(ctx, order.UserID, 10, 0)
		require.NoError(t, err)
		require.Len(t, notifs, 2)

		var messages []string
		for _, n := range notifs {
			messages = append(messages, n.Message)
		}
		joined := strings.Join(messages, " | ")
		assert.Contains(t, joined, "payment received for order "+order.ID.String())
		assert.Contains(t, joined, "has shipped")
	})
}
