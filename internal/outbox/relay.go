package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
)

const (
	defaultBatchSize  = 100
	defaultMaxBackoff = 30 * time.Second
)

// RelayWorker polls unpublished outbox_events rows and publishes them to Kafka/Redpanda.
// Delivery semantics are at-least-once: if marking published_at fails after a successful publish,
// or if the worker restarts mid-batch, the event will be re-published on the next cycle.
type RelayWorker struct {
	repo         repository.OutboxRepository
	publisher    EventPublisher
	logger       *slog.Logger
	pollInterval time.Duration
	batchSize    int
	maxBackoff   time.Duration
}

// NewRelayWorker constructs an outbox RelayWorker.
func NewRelayWorker(
	repo repository.OutboxRepository,
	publisher EventPublisher,
	logger *slog.Logger,
	pollInterval time.Duration,
) *RelayWorker {
	if logger == nil {
		logger = slog.Default()
	}
	if pollInterval <= 0 {
		pollInterval = time.Second
	}
	return &RelayWorker{
		repo:         repo,
		publisher:    publisher,
		logger:       logger,
		pollInterval: pollInterval,
		batchSize:    defaultBatchSize,
		maxBackoff:   defaultMaxBackoff,
	}
}

// Run polls and publishes outbox events until ctx is cancelled, backing off on consecutive failures.
func (w *RelayWorker) Run(ctx context.Context) {
	w.logger.Info("outbox relay worker started", slog.Duration("poll_interval", w.pollInterval))
	backoff := w.pollInterval

	for {
		if err := w.PollOnce(ctx); err != nil {
			if ctx.Err() != nil {
				w.logger.Info("outbox relay worker stopping")
				return
			}
			backoff = nextBackoff(backoff, w.pollInterval, w.maxBackoff)
			w.logger.Warn("outbox poll cycle failed, backing off",
				slog.Duration("backoff", backoff),
				slog.String("error", err.Error()),
			)
		} else {
			backoff = w.pollInterval
		}

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			w.logger.Info("outbox relay worker stopped")
			return
		case <-timer.C:
		}
	}
}

// PollOnce fetches up to batchSize unpublished events and publishes them in order.
func (w *RelayWorker) PollOnce(ctx context.Context) error {
	events, err := w.repo.ListUnpublished(ctx, w.batchSize)
	if err != nil {
		return fmt.Errorf("list unpublished outbox events: %w", err)
	}

	for _, ev := range events {
		if err := ctx.Err(); err != nil {
			return err
		}

		topic, err := topicForEvent(ev)
		if err != nil {
			w.logger.Error("unknown outbox event type",
				slog.String("event_id", ev.ID.String()),
				slog.String("order_id", ev.AggregateID.String()),
				slog.String("event_type", ev.EventType),
				slog.String("error", err.Error()),
			)
			return err
		}

		headers := map[string]string{
			"event_id":       ev.ID.String(),
			"event_type":     ev.EventType,
			"aggregate_type": ev.AggregateType,
		}

		if err := w.publisher.Publish(ctx, topic, ev.AggregateID.String(), ev.Payload, headers); err != nil {
			w.logger.Error("failed to publish outbox event",
				slog.String("event_id", ev.ID.String()),
				slog.String("order_id", ev.AggregateID.String()),
				slog.String("event_type", ev.EventType),
				slog.String("topic", topic),
				slog.String("error", err.Error()),
			)
			return err
		}

		if err := w.repo.MarkPublished(ctx, ev.ID, time.Now().UTC()); err != nil {
			w.logger.Error("published outbox event but failed to mark published_at",
				slog.String("event_id", ev.ID.String()),
				slog.String("order_id", ev.AggregateID.String()),
				slog.String("topic", topic),
				slog.String("error", err.Error()),
			)
			return err
		}

		w.logger.Info("published outbox event",
			slog.String("event_id", ev.ID.String()),
			slog.String("order_id", ev.AggregateID.String()),
			slog.String("event_type", ev.EventType),
			slog.String("topic", topic),
		)
	}

	return nil
}

func topicForEvent(ev models.OutboxEvent) (string, error) {
	switch ev.EventType {
	case models.OutboxEventOrderCreated,
		models.OutboxEventOrderPaid,
		models.OutboxEventOrderShipped,
		models.OutboxEventOrderCancelled:
		return TopicOrdersCreated, nil
	default:
		return "", fmt.Errorf("unsupported event type %q", ev.EventType)
	}
}

func nextBackoff(current, minBackoff, maxBackoff time.Duration) time.Duration {
	if current < minBackoff {
		return minBackoff
	}
	doubled := current * 2
	if doubled > maxBackoff {
		return maxBackoff
	}
	return doubled
}
