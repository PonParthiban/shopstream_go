package analytics

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultAnalyticsTestBrokers = "localhost:19092"
	defaultAnalyticsTestCHAddr  = "localhost:19000"
	defaultAnalyticsTestCHDB    = "shopstream_analytics"
	defaultAnalyticsTestCHUser  = "shopstream"
	defaultAnalyticsTestCHPass  = "shopstream_dev_password"
)

func setupAnalyticsIntegration(t *testing.T) (*ClickHouseWriter, []string) {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping ClickHouse/Redpanda analytics integration test; set INTEGRATION_TESTS=true to run")
	}

	brokersRaw := strings.TrimSpace(os.Getenv("REDPANDA_BROKERS"))
	if brokersRaw == "" {
		brokersRaw = defaultAnalyticsTestBrokers
	}
	brokers := strings.Split(brokersRaw, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	chAddr := strings.TrimSpace(os.Getenv("CLICKHOUSE_ADDR"))
	if chAddr == "" {
		chAddr = defaultAnalyticsTestCHAddr
	}
	chDB := strings.TrimSpace(os.Getenv("CLICKHOUSE_DB"))
	if chDB == "" {
		chDB = defaultAnalyticsTestCHDB
	}
	chUser := strings.TrimSpace(os.Getenv("CLICKHOUSE_USER"))
	if chUser == "" {
		chUser = defaultAnalyticsTestCHUser
	}
	chPass := strings.TrimSpace(os.Getenv("CLICKHOUSE_PASSWORD"))
	if chPass == "" {
		chPass = defaultAnalyticsTestCHPass
	}

	writer, err := NewClickHouseWriter(chAddr, chDB, chUser, chPass)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })

	ctx := context.Background()
	require.NoError(t, writer.Ping(ctx))
	require.NoError(t, writer.EnsureSchema(ctx))
	require.NoError(t, writer.Conn().Exec(ctx, "TRUNCATE TABLE IF EXISTS shopstream_analytics.order_item_events"))

	return writer, brokers
}

func createAnalyticsTopicAndPublish(t *testing.T, brokers []string, topic string, recs []*kgo.Record) {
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

	for _, rec := range recs {
		require.NoError(t, client.ProduceSync(ctx, rec).FirstErr())
	}
}

func buildLifecycleRecord(t *testing.T, topic string, eventType string, order models.Order, prevStatus models.OrderStatus, eventTime time.Time) *kgo.Record {
	t.Helper()
	payload, err := json.Marshal(models.OrderLifecyclePayload{
		Order:          order,
		PreviousStatus: prevStatus,
	})
	require.NoError(t, err)

	return &kgo.Record{
		Topic:     topic,
		Key:       []byte(order.ID.String()),
		Value:     payload,
		Timestamp: eventTime,
		Headers: []kgo.RecordHeader{
			{Key: "event_id", Value: []byte(uuid.NewString())},
			{Key: "event_type", Value: []byte(eventType)},
			{Key: "aggregate_type", Value: []byte(models.OutboxAggregateOrder)},
		},
	}
}

type flakyClickHouseWriter struct {
	inner    BatchWriter
	failNext int
}

func (f *flakyClickHouseWriter) Ping(ctx context.Context) error { return f.inner.Ping(ctx) }
func (f *flakyClickHouseWriter) EnsureSchema(ctx context.Context) error {
	return f.inner.EnsureSchema(ctx)
}
func (f *flakyClickHouseWriter) Close() error { return f.inner.Close() }
func (f *flakyClickHouseWriter) WriteBatch(ctx context.Context, rows []OrderItemEventRow) error {
	if f.failNext > 0 {
		f.failNext--
		return errors.New("simulated ClickHouse unavailability")
	}
	return f.inner.WriteBatch(ctx, rows)
}

func TestAnalyticsConsumer_BatchAggregateTimingAndRecovery_Integration(t *testing.T) {
	writer, brokers := setupAnalyticsIntegration(t)
	ctx := context.Background()

	t.Run("batch insert, aggregate query, and lifecycle timing query", func(t *testing.T) {
		topic := "shopstream.orders.created.ch." + uuid.NewString()[:8]
		group := "shopstream-analytics-it-" + uuid.NewString()[:8]

		orderID := uuid.New()
		userID := uuid.New()
		prod1 := uuid.New()
		prod2 := uuid.New()
		placedAt := time.Now().UTC().Truncate(time.Millisecond)

		baseOrder := models.Order{
			ID:     orderID,
			UserID: userID,
			Items: []models.OrderItem{
				{ProductID: prod1, Quantity: 2, UnitPriceCents: 2500}, // line total = 5000
				{ProductID: prod2, Quantity: 1, UnitPriceCents: 4000}, // line total = 4000
			},
			TotalAmountCents: 9000,
			Status:           models.OrderStatusPending,
			CreatedAt:        placedAt,
		}
		paidOrder := baseOrder
		paidOrder.Status = models.OrderStatusPaid
		shippedOrder := baseOrder
		shippedOrder.Status = models.OrderStatusShipped

		recs := []*kgo.Record{
			buildLifecycleRecord(t, topic, models.OutboxEventOrderCreated, baseOrder, "", placedAt),
			buildLifecycleRecord(t, topic, models.OutboxEventOrderPaid, paidOrder, models.OrderStatusPending, placedAt.Add(500*time.Millisecond)),
			buildLifecycleRecord(t, topic, models.OutboxEventOrderShipped, shippedOrder, models.OrderStatusPaid, placedAt.Add(1500*time.Millisecond)),
		}
		createAnalyticsTopicAndPublish(t, brokers, topic, recs)

		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		consumer, err := NewConsumer(brokers, group, topic, writer, 3, 5*time.Second, logger)
		require.NoError(t, err)
		defer consumer.Close()

		// Run Step until batchSize=3 triggers WriteBatch (6 rows = 3 events * 2 items).
		stepCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		for len(consumer.pendingRecords) > 0 || func() bool {
			var cnt uint64
			_ = writer.Conn().QueryRow(ctx, "SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1", orderID).Scan(&cnt)
			return cnt < 6
		}() {
			err := consumer.Step(stepCtx)
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				require.NoError(t, err)
			}
			var cnt uint64
			require.NoError(t, writer.Conn().QueryRow(ctx, "SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1", orderID).Scan(&cnt))
			if cnt == 6 {
				break
			}
		}

		// 1. Assert all 6 rows exist with expected event_types, status, and previous_status.
		var totalRows uint64
		require.NoError(t, writer.Conn().QueryRow(ctx,
			"SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1",
			orderID,
		).Scan(&totalRows))
		assert.Equal(t, uint64(6), totalRows)

		var shippedPrev string
		require.NoError(t, writer.Conn().QueryRow(ctx,
			"SELECT previous_status FROM shopstream_analytics.order_item_events WHERE order_id = $1 AND event_type = 'OrderShipped' LIMIT 1",
			orderID,
		).Scan(&shippedPrev))
		assert.Equal(t, "paid", shippedPrev)

		// 2. Assert aggregate query correctness.
		var createdLineSum int64
		require.NoError(t, writer.Conn().QueryRow(ctx,
			"SELECT sum(line_total_cents) FROM shopstream_analytics.order_item_events WHERE order_id = $1 AND event_type = 'OrderCreated'",
			orderID,
		).Scan(&createdLineSum))
		assert.Equal(t, int64(9000), createdLineSum)

		// 3. Assert lifecycle-timing query returns sane duration between OrderCreated and OrderShipped.
		var durationMs int64
		require.NoError(t, writer.Conn().QueryRow(ctx,
			"SELECT dateDiff('millisecond', minIf(event_time, event_type = 'OrderCreated'), maxIf(event_time, event_type = 'OrderShipped')) FROM shopstream_analytics.order_item_events WHERE order_id = $1",
			orderID,
		).Scan(&durationMs))
		assert.GreaterOrEqual(t, durationMs, int64(1000))
	})

	t.Run("failure does not commit offsets and recovers on restart", func(t *testing.T) {
		topic := "shopstream.orders.created.ch." + uuid.NewString()[:8]
		group := "shopstream-analytics-it-" + uuid.NewString()[:8]

		order := models.Order{
			ID:               uuid.New(),
			UserID:           uuid.New(),
			Items:            []models.OrderItem{{ProductID: uuid.New(), Quantity: 3, UnitPriceCents: 1200}},
			TotalAmountCents: 3600,
			Status:           models.OrderStatusPending,
			CreatedAt:        time.Now().UTC().Truncate(time.Millisecond),
		}
		createAnalyticsTopicAndPublish(t, brokers, topic, []*kgo.Record{
			buildLifecycleRecord(t, topic, models.OutboxEventOrderCreated, order, "", order.CreatedAt),
		})

		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		flaky := &flakyClickHouseWriter{inner: writer, failNext: 1}
		consumer1, err := NewConsumer(brokers, group, topic, flaky, 1, 5*time.Second, logger)
		require.NoError(t, err)

		stepCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = consumer1.Step(stepCtx)
		cancel()
		require.Error(t, err)
		consumer1.Close()

		// Confirm 0 rows written to ClickHouse after failure
		var cntBefore uint64
		require.NoError(t, writer.Conn().QueryRow(ctx,
			"SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1",
			order.ID,
		).Scan(&cntBefore))
		assert.Equal(t, uint64(0), cntBefore)

		// New consumer in same group receives uncommitted record and persists it to ClickHouse
		consumer2, err := NewConsumer(brokers, group, topic, writer, 1, 5*time.Second, logger)
		require.NoError(t, err)
		defer consumer2.Close()

		recoverCtx, recoverCancel := context.WithTimeout(ctx, 10*time.Second)
		defer recoverCancel()
		require.NoError(t, consumer2.Step(recoverCtx))

		var cntAfter uint64
		require.NoError(t, writer.Conn().QueryRow(ctx,
			"SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1",
			order.ID,
		).Scan(&cntAfter))
		assert.Equal(t, uint64(1), cntAfter)
	})
}
