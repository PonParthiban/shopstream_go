package outbox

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
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultIntegrationDBURL   = "postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"
	defaultIntegrationBrokers = "localhost:19092"
)

func setupOutboxIntegrationDeps(t *testing.T) (*pgxpool.Pool, []string) {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping Redpanda/Postgres integration test; set INTEGRATION_TESTS=true to run")
	}

	dbURL := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dbURL == "" {
		dbURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	}
	if dbURL == "" {
		dbURL = defaultIntegrationDBURL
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
		brokersRaw = defaultIntegrationBrokers
	}
	brokers := strings.Split(brokersRaw, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	return pool, brokers
}

func consumeMatchingRecords(t *testing.T, brokers []string, topic, targetKey string, expectedCount int, timeout time.Duration) []*kgo.Record {
	t.Helper()

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer consumer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	matched := make([]*kgo.Record, 0, expectedCount)
	for len(matched) < expectedCount {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			require.NoError(t, err, "failed while consuming from Redpanda")
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			if string(rec.Key) == targetKey {
				matched = append(matched, rec)
			}
		})
	}
	return matched
}

type flakyPublisherWrapper struct {
	inner    EventPublisher
	failNext int
}

func (f *flakyPublisherWrapper) Ping(ctx context.Context) error { return f.inner.Ping(ctx) }
func (f *flakyPublisherWrapper) EnsureTopic(ctx context.Context, topic string) error {
	return f.inner.EnsureTopic(ctx, topic)
}
func (f *flakyPublisherWrapper) Close() { f.inner.Close() }
func (f *flakyPublisherWrapper) Publish(ctx context.Context, topic, key string, value []byte, headers map[string]string) error {
	if f.failNext > 0 {
		f.failNext--
		return errors.New("simulated transient Redpanda outage")
	}
	return f.inner.Publish(ctx, topic, key, value, headers)
}

func TestRelayWorker_RealRedpandaPublishRetryAndOrdering_Integration(t *testing.T) {
	pool, brokers := setupOutboxIntegrationDeps(t)
	ctx := context.Background()

	outboxRepo := repository.NewPostgresOutboxRepository(pool)
	realPub, err := NewKafkaPublisher(brokers)
	require.NoError(t, err)
	defer realPub.Close()

	require.NoError(t, realPub.Ping(ctx))
	require.NoError(t, realPub.EnsureTopic(ctx, TopicOrdersCreated))

	t.Run("publishes to real Redpanda, retries outage, and marks published_at", func(t *testing.T) {
		orderID := uuid.New()
		payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"status":"pending","total_amount_cents":4200}`, orderID))
		ev := &models.OutboxEvent{
			ID:            uuid.New(),
			AggregateType: models.OutboxAggregateOrder,
			AggregateID:   orderID,
			EventType:     models.OutboxEventOrderCreated,
			Payload:       payload,
			CreatedAt:     time.Now().UTC(),
		}
		require.NoError(t, outboxRepo.Insert(ctx, ev))

		flakyPub := &flakyPublisherWrapper{inner: realPub, failNext: 1}
		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		worker := NewRelayWorker(outboxRepo, flakyPub, logger, 100*time.Millisecond)

		// First poll hits transient outage: published_at remains NULL
		require.Error(t, worker.PollOnce(ctx))
		var publishedAt *time.Time
		require.NoError(t, pool.QueryRow(ctx, "SELECT published_at FROM outbox_events WHERE id = $1", ev.ID).Scan(&publishedAt))
		assert.Nil(t, publishedAt)

		// Second poll succeeds: message lands on Redpanda and published_at is set
		require.NoError(t, worker.PollOnce(ctx))
		require.NoError(t, pool.QueryRow(ctx, "SELECT published_at FROM outbox_events WHERE id = $1", ev.ID).Scan(&publishedAt))
		assert.NotNil(t, publishedAt)

		records := consumeMatchingRecords(t, brokers, TopicOrdersCreated, orderID.String(), 1, 10*time.Second)
		require.Len(t, records, 1)
		assert.JSONEq(t, string(payload), string(records[0].Value))

		var gotEventID string
		for _, h := range records[0].Headers {
			if h.Key == "event_id" {
				gotEventID = string(h.Value)
			}
		}
		assert.Equal(t, ev.ID.String(), gotEventID)
	})

	t.Run("preserves partition and order by aggregate_id key", func(t *testing.T) {
		orderID := uuid.New()
		baseTime := time.Now().UTC()
		for seq := 0; seq < 5; seq++ {
			ev := &models.OutboxEvent{
				ID:            uuid.New(),
				AggregateType: models.OutboxAggregateOrder,
				AggregateID:   orderID,
				EventType:     models.OutboxEventOrderCreated,
				Payload:       json.RawMessage(fmt.Sprintf(`{"id":%q,"seq":%d}`, orderID, seq)),
				CreatedAt:     baseTime.Add(time.Duration(seq) * time.Millisecond),
			}
			require.NoError(t, outboxRepo.Insert(ctx, ev))
		}

		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
		worker := NewRelayWorker(outboxRepo, realPub, logger, 100*time.Millisecond)
		require.NoError(t, worker.PollOnce(ctx))

		records := consumeMatchingRecords(t, brokers, TopicOrdersCreated, orderID.String(), 5, 10*time.Second)
		require.Len(t, records, 5)

		partition := records[0].Partition
		for seq, rec := range records {
			assert.Equal(t, partition, rec.Partition, "all events for the same order_id must land on one partition")
			var body struct {
				Seq int `json:"seq"`
			}
			require.NoError(t, json.Unmarshal(rec.Value, &body))
			assert.Equal(t, seq, body.Seq)
		}
	})
}
