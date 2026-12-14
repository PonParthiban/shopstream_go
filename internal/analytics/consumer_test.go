package analytics

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

type stubSource struct {
	mu        sync.Mutex
	batches   [][]*kgo.Record
	committed []*kgo.Record
}

func (s *stubSource) Poll(ctx context.Context) ([]*kgo.Record, error) {
	s.mu.Lock()
	if len(s.batches) > 0 {
		next := s.batches[0]
		s.batches = s.batches[1:]
		s.mu.Unlock()
		return next, nil
	}
	s.mu.Unlock()

	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *stubSource) Commit(_ context.Context, recs []*kgo.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = append(s.committed, recs...)
	return nil
}

func (s *stubSource) Ping(context.Context) error                { return nil }
func (s *stubSource) EnsureTopic(context.Context, string) error { return nil }
func (s *stubSource) Close()                                    {}

func (s *stubSource) committedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.committed)
}

type stubWriter struct {
	mu        sync.Mutex
	failNext  int
	failErr   error
	batches   [][]OrderItemEventRow
	totalRows int
}

func (w *stubWriter) Ping(context.Context) error         { return nil }
func (w *stubWriter) EnsureSchema(context.Context) error { return nil }
func (w *stubWriter) Close() error                       { return nil }

func (w *stubWriter) WriteBatch(_ context.Context, rows []OrderItemEventRow) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.failNext > 0 {
		w.failNext--
		return w.failErr
	}
	copied := make([]OrderItemEventRow, len(rows))
	copy(copied, rows)
	w.batches = append(w.batches, copied)
	w.totalRows += len(copied)
	return nil
}

func (w *stubWriter) snapshot() ([][]OrderItemEventRow, int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.batches, w.totalRows
}

func makeOrderRecord(t *testing.T, eventType string, prev models.OrderStatus, status models.OrderStatus, itemsCount int, offset int64) *kgo.Record {
	t.Helper()
	items := make([]models.OrderItem, 0, itemsCount)
	var total int64
	for i := 0; i < itemsCount; i++ {
		items = append(items, models.OrderItem{
			ProductID:      uuid.New(),
			Quantity:       2,
			UnitPriceCents: 1500,
		})
		total += 3000
	}
	payload, err := json.Marshal(models.OrderLifecyclePayload{
		Order: models.Order{
			ID:               uuid.New(),
			UserID:           uuid.New(),
			Items:            items,
			TotalAmountCents: total,
			Status:           status,
			CreatedAt:        time.Now().UTC(),
		},
		PreviousStatus: prev,
	})
	require.NoError(t, err)

	return &kgo.Record{
		Topic:     "shopstream.orders.created",
		Offset:    offset,
		Value:     payload,
		Timestamp: time.Now().UTC(),
		Headers: []kgo.RecordHeader{
			{Key: "event_id", Value: []byte(uuid.NewString())},
			{Key: "event_type", Value: []byte(eventType)},
		},
	}
}

func TestConsumer_FlushesOnBatchSize(t *testing.T) {
	src := &stubSource{
		batches: [][]*kgo.Record{
			{
				makeOrderRecord(t, models.OutboxEventOrderCreated, "", models.OrderStatusPending, 2, 0),
				makeOrderRecord(t, models.OutboxEventOrderPaid, models.OrderStatusPending, models.OrderStatusPaid, 1, 1),
				makeOrderRecord(t, models.OutboxEventOrderShipped, models.OrderStatusPaid, models.OrderStatusShipped, 1, 2),
			},
		},
	}
	writer := &stubWriter{}
	logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	consumer := newConsumerWithSource(src, writer, "shopstream-analytics", "shopstream.orders.created", 2, 10*time.Second, logger)

	// Step processes 3 records with batchSize=2: flushes first 2 records (3 rows), buffers 3rd record.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.NoError(t, consumer.Step(ctx))

	batches, totalRows := writer.snapshot()
	require.Len(t, batches, 1)
	assert.Equal(t, 3, totalRows)
	assert.Equal(t, 2, src.committedCount())

	// Explicit Flush drains the remaining 3rd record
	require.NoError(t, consumer.Flush(context.Background()))
	batches, totalRows = writer.snapshot()
	require.Len(t, batches, 2)
	assert.Equal(t, 4, totalRows)
	assert.Equal(t, 3, src.committedCount())
}

func TestConsumer_FlushesOnTimeIntervalAndRetriesOnFailure(t *testing.T) {
	rec := makeOrderRecord(t, models.OutboxEventOrderCreated, "", models.OrderStatusPending, 2, 0)
	src := &stubSource{
		batches: [][]*kgo.Record{{rec}},
	}
	writer := &stubWriter{
		failNext: 1,
		failErr:  errors.New("clickhouse temporarily unreachable"),
	}
	logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	consumer := newConsumerWithSource(src, writer, "shopstream-analytics", "shopstream.orders.created", 50, 30*time.Millisecond, logger)

	// 1. First Step buffers 1 record (below batchSize=50 and before batchInterval=30ms).
	ctx1, cancel1 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel1()
	require.NoError(t, consumer.Step(ctx1))
	assert.Equal(t, 0, src.committedCount())

	// 2. After batchInterval elapses, Step triggers time-based Flush -> fails once, commits 0 offsets.
	time.Sleep(40 * time.Millisecond)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	err := consumer.Step(ctx2)
	require.Error(t, err)
	assert.Equal(t, 0, src.committedCount(), "offsets must NOT be committed when ClickHouse write fails")

	// 3. Next Step retries buffered batch once ClickHouse recovers, commits offsets, then polls until ctx3 deadline.
	ctx3, cancel3 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel3()
	err = consumer.Step(ctx3)
	assert.True(t, err == nil || errors.Is(err, context.DeadlineExceeded))

	batches, totalRows := writer.snapshot()
	require.Len(t, batches, 1)
	assert.Equal(t, 2, totalRows)
	assert.Equal(t, 1, src.committedCount())
}

func TestConsumer_RunFlushesBufferedBatchOnGracefulShutdown(t *testing.T) {
	rec := makeOrderRecord(t, models.OutboxEventOrderCreated, "", models.OrderStatusPending, 1, 0)
	src := &stubSource{batches: [][]*kgo.Record{{rec}}}
	writer := &stubWriter{}
	logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	consumer := newConsumerWithSource(src, writer, "shopstream-analytics", "shopstream.orders.created", 100, 5*time.Second, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(ctx)
	}()

	// Allow consumer to poll the 1 record into buffer (below batchSize=100, before batchInterval=5s), then cancel.
	time.Sleep(40 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("analytics consumer did not shut down in time")
	}

	_, totalRows := writer.snapshot()
	assert.Equal(t, 1, totalRows)
	assert.Equal(t, 1, src.committedCount())
}

func TestParseOrderItemRows_ValidationAndExpansion(t *testing.T) {
	_, err := ParseOrderItemRows(map[string]string{}, []byte(`{}`), time.Now())
	assert.ErrorIs(t, err, ErrPermanent)

	_, err = ParseOrderItemRows(map[string]string{"event_id": uuid.NewString()}, []byte(`{bad`), time.Now())
	assert.ErrorIs(t, err, ErrPermanent)

	rec := makeOrderRecord(t, models.OutboxEventOrderPaid, models.OrderStatusPending, models.OrderStatusPaid, 2, 0)
	rows, err := ParseRecordRows(rec)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, models.OutboxEventOrderPaid, rows[0].EventType)
	assert.Equal(t, string(models.OrderStatusPending), rows[0].PreviousStatus)
	assert.Equal(t, string(models.OrderStatusPaid), rows[0].Status)
	assert.Equal(t, int64(3000), rows[0].LineTotalCents)
	assert.Equal(t, int64(6000), rows[0].OrderTotalCents)
}
