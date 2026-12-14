package outbox

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type publishedMessage struct {
	topic   string
	key     string
	value   []byte
	headers map[string]string
}

type stubPublisher struct {
	mu       sync.Mutex
	failNext int
	failErr  error
	messages []publishedMessage
}

func (s *stubPublisher) Ping(context.Context) error { return nil }

func (s *stubPublisher) EnsureTopic(context.Context, string) error { return nil }

func (s *stubPublisher) Close() {}

func (s *stubPublisher) Publish(_ context.Context, topic, key string, value []byte, headers map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failNext > 0 {
		s.failNext--
		return s.failErr
	}

	copied := make([]byte, len(value))
	copy(copied, value)
	s.messages = append(s.messages, publishedMessage{
		topic:   topic,
		key:     key,
		value:   copied,
		headers: headers,
	})
	return nil
}

func (s *stubPublisher) snapshot() []publishedMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]publishedMessage, len(s.messages))
	copy(out, s.messages)
	return out
}

func TestRelayWorker_PollOncePublishesAndRetriesAfterOutage(t *testing.T) {
	ctx := context.Background()
	repo := repository.NewInMemoryOutboxRepository()

	orderID := uuid.New()
	ev := &models.OutboxEvent{
		ID:            uuid.New(),
		AggregateType: models.OutboxAggregateOrder,
		AggregateID:   orderID,
		EventType:     models.OutboxEventOrderCreated,
		Payload:       []byte(`{"id":"` + orderID.String() + `"}`),
		CreatedAt:     time.Now().UTC(),
	}
	require.NoError(t, repo.Insert(ctx, ev))

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	pub := &stubPublisher{
		failNext: 1,
		failErr:  errors.New("broker unreachable"),
	}
	worker := NewRelayWorker(repo, pub, logger, 50*time.Millisecond)

	// 1. First poll fails: event stays unpublished and is not dropped
	err := worker.PollOnce(ctx)
	require.Error(t, err)
	assert.Empty(t, pub.snapshot())

	unpublished, err := repo.ListUnpublished(ctx, 10)
	require.NoError(t, err)
	require.Len(t, unpublished, 1)
	assert.Nil(t, unpublished[0].PublishedAt)
	assert.Contains(t, logBuf.String(), "failed to publish outbox event")

	// 2. Second poll succeeds once broker recovers: event is published keyed by orderID and marked published
	require.NoError(t, worker.PollOnce(ctx))

	msgs := pub.snapshot()
	require.Len(t, msgs, 1)
	assert.Equal(t, TopicOrdersCreated, msgs[0].topic)
	assert.Equal(t, orderID.String(), msgs[0].key)
	assert.Equal(t, ev.ID.String(), msgs[0].headers["event_id"])
	assert.Equal(t, models.OutboxEventOrderCreated, msgs[0].headers["event_type"])

	remaining, err := repo.ListUnpublished(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, remaining)
	assert.Contains(t, logBuf.String(), "published outbox event")
}

func TestRelayWorker_RunRespectsGracefulShutdownAndBackoff(t *testing.T) {
	repo := repository.NewInMemoryOutboxRepository()
	ev := &models.OutboxEvent{
		ID:            uuid.New(),
		AggregateType: models.OutboxAggregateOrder,
		AggregateID:   uuid.New(),
		EventType:     models.OutboxEventOrderCreated,
		Payload:       []byte(`{"ok":true}`),
		CreatedAt:     time.Now().UTC(),
	}
	require.NoError(t, repo.Insert(context.Background(), ev))

	pub := &stubPublisher{
		failNext: 1,
		failErr:  errors.New("transient outage"),
	}
	logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	worker := NewRelayWorker(repo, pub, logger, 20*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		return len(pub.snapshot()) == 1
	}, time.Second, 10*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay worker did not shut down cleanly after context cancellation")
	}
}

func TestRelayWorker_RoutesAllOrderLifecycleEvents(t *testing.T) {
	ctx := context.Background()
	repo := repository.NewInMemoryOutboxRepository()
	pub := &stubPublisher{}
	worker := NewRelayWorker(repo, pub, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), 50*time.Millisecond)

	orderID := uuid.New()
	eventTypes := []string{
		models.OutboxEventOrderCreated,
		models.OutboxEventOrderPaid,
		models.OutboxEventOrderShipped,
		models.OutboxEventOrderCancelled,
	}
	for i, et := range eventTypes {
		require.NoError(t, repo.Insert(ctx, &models.OutboxEvent{
			ID:            uuid.New(),
			AggregateType: models.OutboxAggregateOrder,
			AggregateID:   orderID,
			EventType:     et,
			Payload:       []byte(`{"id":"` + orderID.String() + `"}`),
			CreatedAt:     time.Now().UTC().Add(time.Duration(i) * time.Millisecond),
		}))
	}

	require.NoError(t, worker.PollOnce(ctx))
	msgs := pub.snapshot()
	require.Len(t, msgs, len(eventTypes))
	for i, et := range eventTypes {
		assert.Equal(t, TopicOrdersCreated, msgs[i].topic)
		assert.Equal(t, et, msgs[i].headers["event_type"])
	}
}
