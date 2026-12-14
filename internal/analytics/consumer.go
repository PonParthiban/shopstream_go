package analytics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ErrPermanent indicates a non-retryable malformed message that should be dead-letter logged and skipped.
var ErrPermanent = errors.New("permanent analytics message error")

// recordSource abstracts Kafka polling/committing so batching logic can be unit-tested cleanly.
type recordSource interface {
	Poll(ctx context.Context) ([]*kgo.Record, error)
	Commit(ctx context.Context, recs []*kgo.Record) error
	Ping(ctx context.Context) error
	EnsureTopic(ctx context.Context, topic string) error
	Close()
}

type kgoRecordSource struct {
	client *kgo.Client
}

func newKGORecordSource(brokers []string, group, topic string) (*kgoRecordSource, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka analytics client: %w", err)
	}
	return &kgoRecordSource{client: client}, nil
}

func (s *kgoRecordSource) Poll(ctx context.Context) ([]*kgo.Record, error) {
	fetches := s.client.PollFetches(ctx)
	if errs := fetches.Errors(); len(errs) > 0 {
		return nil, errs[0].Err
	}
	var recs []*kgo.Record
	fetches.EachRecord(func(r *kgo.Record) {
		recs = append(recs, r)
	})
	return recs, nil
}

func (s *kgoRecordSource) Commit(ctx context.Context, recs []*kgo.Record) error {
	if len(recs) == 0 {
		return nil
	}
	return s.client.CommitRecords(ctx, recs...)
}

func (s *kgoRecordSource) Ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return s.client.Ping(pingCtx)
}

func (s *kgoRecordSource) EnsureTopic(ctx context.Context, topic string) error {
	admin := kadm.NewClient(s.client)
	ensureCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := admin.CreateTopics(ensureCtx, 1, 1, nil, topic)
	if err != nil {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

func (s *kgoRecordSource) Close() {
	s.client.Close()
}

// Consumer buffers order lifecycle Kafka records and flushes them in batches to ClickHouse.
// Kafka offsets are committed only after WriteBatch succeeds (best-effort at-least-once; duplicates
// are possible on failure/restart and accepted for analytics).
type Consumer struct {
	source        recordSource
	writer        BatchWriter
	logger        *slog.Logger
	topic         string
	group         string
	batchSize     int
	batchInterval time.Duration
	flushTimeout  time.Duration

	pendingRows    []OrderItemEventRow
	pendingRecords []*kgo.Record
	lastFlush      time.Time
}

// NewConsumer constructs a batched ClickHouse analytics Kafka consumer.
func NewConsumer(
	brokers []string,
	group, topic string,
	writer BatchWriter,
	batchSize int,
	batchInterval time.Duration,
	logger *slog.Logger,
) (*Consumer, error) {
	src, err := newKGORecordSource(brokers, group, topic)
	if err != nil {
		return nil, err
	}
	return newConsumerWithSource(src, writer, group, topic, batchSize, batchInterval, logger), nil
}

func newConsumerWithSource(
	src recordSource,
	writer BatchWriter,
	group, topic string,
	batchSize int,
	batchInterval time.Duration,
	logger *slog.Logger,
) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}
	if batchSize <= 0 {
		batchSize = 100
	}
	if batchInterval <= 0 {
		batchInterval = 2 * time.Second
	}
	return &Consumer{
		source:        src,
		writer:        writer,
		logger:        logger,
		topic:         topic,
		group:         group,
		batchSize:     batchSize,
		batchInterval: batchInterval,
		flushTimeout:  10 * time.Second,
		lastFlush:     time.Now(),
	}
}

// Ping checks Redpanda broker connectivity.
func (c *Consumer) Ping(ctx context.Context) error {
	return c.source.Ping(ctx)
}

// EnsureTopic creates the subscribed topic if missing.
func (c *Consumer) EnsureTopic(ctx context.Context) error {
	return c.source.EnsureTopic(ctx, c.topic)
}

// Close closes the underlying Kafka consumer client.
func (c *Consumer) Close() {
	c.source.Close()
}

type pollResult struct {
	recs []*kgo.Record
	err  error
}

// Run continuously polls Kafka records on an uninterrupted poll context (so consumer group
// rebalancing is never aborted by short batch intervals), buffers up to batchSize or batchInterval,
// writes batches to ClickHouse, and flushes any remaining buffered records on shutdown.
func (c *Consumer) Run(ctx context.Context) {
	c.logger.Info("analytics consumer started",
		slog.String("group", c.group),
		slog.String("topic", c.topic),
		slog.Int("batch_size", c.batchSize),
		slog.Duration("batch_interval", c.batchInterval),
	)

	pollCh := make(chan pollResult)
	pollerDone := make(chan struct{})
	go func() {
		defer close(pollerDone)
		backoff := 200 * time.Millisecond
		const maxBackoff = 10 * time.Second
		for {
			if ctx.Err() != nil {
				return
			}
			recs, err := c.source.Poll(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				select {
				case pollCh <- pollResult{err: err}:
				case <-ctx.Done():
					return
				}
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				continue
			}
			backoff = 200 * time.Millisecond
			if len(recs) == 0 {
				continue
			}
			select {
			case pollCh <- pollResult{recs: recs}:
			case <-ctx.Done():
				return
			}
		}
	}()

	flushTicker := time.NewTicker(c.batchInterval)
	defer flushTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			c.flushOnShutdown()
			<-pollerDone
			return

		case res := <-pollCh:
			if res.err != nil {
				c.logger.Warn("analytics consumer poll error", slog.String("error", res.err.Error()))
				continue
			}
			if err := c.bufferRecords(ctx, res.recs); err != nil && ctx.Err() == nil {
				c.logger.Warn("analytics batch flush failed; will retry", slog.String("error", err.Error()))
			}

		case <-flushTicker.C:
			if len(c.pendingRecords) > 0 && time.Since(c.lastFlush) >= c.batchInterval {
				if err := c.Flush(ctx); err != nil && ctx.Err() == nil {
					c.logger.Warn("analytics interval flush failed; will retry", slog.String("error", err.Error()))
				}
			}
		}
	}
}

func (c *Consumer) bufferRecords(ctx context.Context, recs []*kgo.Record) error {
	var deadLetterRecs []*kgo.Record
	for _, rec := range recs {
		rows, parseErr := ParseRecordRows(rec)
		if parseErr != nil {
			if errors.Is(parseErr, ErrPermanent) {
				c.logger.Error("dead-lettering malformed analytics message",
					slog.String("topic", rec.Topic),
					slog.Int("partition", int(rec.Partition)),
					slog.Int64("offset", rec.Offset),
					slog.String("key", string(rec.Key)),
					slog.String("payload", string(rec.Value)),
					slog.String("error", parseErr.Error()),
				)
				deadLetterRecs = append(deadLetterRecs, rec)
				continue
			}
			return parseErr
		}

		c.pendingRows = append(c.pendingRows, rows...)
		c.pendingRecords = append(c.pendingRecords, rec)

		if len(c.pendingRecords) >= c.batchSize {
			if err := c.Flush(ctx); err != nil {
				return err
			}
		}
	}

	if len(deadLetterRecs) > 0 {
		if len(c.pendingRecords) == 0 {
			if err := c.source.Commit(ctx, deadLetterRecs); err != nil {
				return fmt.Errorf("commit dead-letter offsets: %w", err)
			}
		} else {
			c.pendingRecords = append(c.pendingRecords, deadLetterRecs...)
		}
	}
	return nil
}

// Step polls once (respecting pollCtx), buffers valid records, and flushes when batchSize or batchInterval triggers.
func (c *Consumer) Step(ctx context.Context) error {
	// If buffered records exist from a prior failed flush, retry flushing before polling more.
	if len(c.pendingRecords) >= c.batchSize || (len(c.pendingRecords) > 0 && time.Since(c.lastFlush) >= c.batchInterval) {
		if err := c.Flush(ctx); err != nil {
			return err
		}
	}

	recs, err := c.source.Poll(ctx)
	if err != nil {
		// On poll deadline/timeout, flush any buffered messages whose interval elapsed.
		if errors.Is(err, context.DeadlineExceeded) && len(c.pendingRecords) > 0 && time.Since(c.lastFlush) >= c.batchInterval {
			return c.Flush(context.Background())
		}
		return err
	}

	var deadLetterRecs []*kgo.Record
	for _, rec := range recs {
		rows, parseErr := ParseRecordRows(rec)
		if parseErr != nil {
			if errors.Is(parseErr, ErrPermanent) {
				c.logger.Error("dead-lettering malformed analytics message",
					slog.String("topic", rec.Topic),
					slog.Int("partition", int(rec.Partition)),
					slog.Int64("offset", rec.Offset),
					slog.String("key", string(rec.Key)),
					slog.String("payload", string(rec.Value)),
					slog.String("error", parseErr.Error()),
				)
				deadLetterRecs = append(deadLetterRecs, rec)
				continue
			}
			return parseErr
		}

		c.pendingRows = append(c.pendingRows, rows...)
		c.pendingRecords = append(c.pendingRecords, rec)

		if len(c.pendingRecords) >= c.batchSize {
			if err := c.Flush(ctx); err != nil {
				return err
			}
		}
	}

	if len(deadLetterRecs) > 0 && len(c.pendingRecords) == 0 {
		if err := c.source.Commit(ctx, deadLetterRecs); err != nil {
			return fmt.Errorf("commit dead-letter offsets: %w", err)
		}
	} else if len(deadLetterRecs) > 0 {
		c.pendingRecords = append(c.pendingRecords, deadLetterRecs...)
	}

	if len(c.pendingRecords) > 0 && time.Since(c.lastFlush) >= c.batchInterval {
		return c.Flush(ctx)
	}

	return nil
}

// Flush writes all currently buffered rows to ClickHouse and commits their Kafka offsets on success.
func (c *Consumer) Flush(ctx context.Context) error {
	if len(c.pendingRecords) == 0 {
		c.lastFlush = time.Now()
		return nil
	}

	if len(c.pendingRows) > 0 {
		if err := c.writer.WriteBatch(ctx, c.pendingRows); err != nil {
			c.logger.Error("failed to write analytics batch to ClickHouse; offsets not committed",
				slog.Int("rows", len(c.pendingRows)),
				slog.Int("records", len(c.pendingRecords)),
				slog.String("error", err.Error()),
			)
			return err
		}
	}

	if err := c.source.Commit(context.Background(), c.pendingRecords); err != nil {
		c.logger.Error("wrote analytics batch but failed to commit Kafka offsets",
			slog.Int("rows", len(c.pendingRows)),
			slog.Int("records", len(c.pendingRecords)),
			slog.String("error", err.Error()),
		)
		return fmt.Errorf("commit analytics offsets: %w", err)
	}

	c.logger.Info("flushed analytics batch to ClickHouse",
		slog.Int("rows", len(c.pendingRows)),
		slog.Int("records", len(c.pendingRecords)),
	)

	c.pendingRows = nil
	c.pendingRecords = nil
	c.lastFlush = time.Now()
	return nil
}

func (c *Consumer) flushOnShutdown() {
	if len(c.pendingRecords) == 0 {
		c.logger.Info("analytics consumer stopped cleanly")
		return
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), c.flushTimeout)
	defer cancel()
	if err := c.Flush(flushCtx); err != nil {
		c.logger.Error("failed to flush remaining analytics batch on shutdown", slog.String("error", err.Error()))
		return
	}
	c.logger.Info("analytics consumer flushed remaining batch and stopped cleanly")
}

// ParseRecordRows converts a Kafka order lifecycle record into one OrderItemEventRow per order item.
func ParseRecordRows(rec *kgo.Record) ([]OrderItemEventRow, error) {
	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	recTime := rec.Timestamp
	if recTime.IsZero() {
		recTime = time.Now().UTC()
	}
	return ParseOrderItemRows(headers, rec.Value, recTime)
}

// ParseOrderItemRows parses event headers and OrderLifecyclePayload JSON into analytics rows.
func ParseOrderItemRows(headers map[string]string, value []byte, eventTime time.Time) ([]OrderItemEventRow, error) {
	rawEventID := headers["event_id"]
	if rawEventID == "" {
		return nil, fmt.Errorf("%w: missing event_id header", ErrPermanent)
	}
	eventID, err := uuid.Parse(rawEventID)
	if err != nil || eventID == uuid.Nil {
		return nil, fmt.Errorf("%w: invalid event_id header %q", ErrPermanent, rawEventID)
	}

	eventType := headers["event_type"]
	if eventType == "" {
		eventType = models.OutboxEventOrderCreated
	}

	var payload models.OrderLifecyclePayload
	if err := json.Unmarshal(value, &payload); err != nil {
		return nil, fmt.Errorf("%w: malformed order payload: %v", ErrPermanent, err)
	}
	if payload.ID == uuid.Nil || payload.UserID == uuid.Nil {
		return nil, fmt.Errorf("%w: order payload missing id or user_id", ErrPermanent)
	}

	createdAt := payload.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = eventTime.UTC()
	}
	if eventTime.IsZero() {
		eventTime = time.Now().UTC()
	} else {
		eventTime = eventTime.UTC()
	}

	if len(payload.Items) == 0 {
		return []OrderItemEventRow{
			{
				EventID:         eventID,
				EventType:       eventType,
				OrderID:         payload.ID,
				UserID:          payload.UserID,
				ProductID:       uuid.Nil,
				Quantity:        0,
				UnitPriceCents:  0,
				LineTotalCents:  0,
				OrderTotalCents: payload.TotalAmountCents,
				Status:          string(payload.Status),
				PreviousStatus:  string(payload.PreviousStatus),
				CreatedAt:       createdAt,
				EventTime:       eventTime,
			},
		}, nil
	}

	rows := make([]OrderItemEventRow, 0, len(payload.Items))
	for _, item := range payload.Items {
		rows = append(rows, OrderItemEventRow{
			EventID:         eventID,
			EventType:       eventType,
			OrderID:         payload.ID,
			UserID:          payload.UserID,
			ProductID:       item.ProductID,
			Quantity:        uint32(item.Quantity),
			UnitPriceCents:  item.UnitPriceCents,
			LineTotalCents:  int64(item.Quantity) * item.UnitPriceCents,
			OrderTotalCents: payload.TotalAmountCents,
			Status:          string(payload.Status),
			PreviousStatus:  string(payload.PreviousStatus),
			CreatedAt:       createdAt,
			EventTime:       eventTime,
		})
	}
	return rows, nil
}
