package notifier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// MessageHandler processes a single Kafka message.
type MessageHandler interface {
	Handle(ctx context.Context, headers map[string]string, value []byte) error
}

// Consumer subscribes to shopstream.orders.created in a consumer group and manually commits offsets
// only after durable dedup + notification persistence succeeds.
type Consumer struct {
	client  *kgo.Client
	handler MessageHandler
	logger  *slog.Logger
	topic   string
	group   string
}

// NewConsumer constructs a Kafka consumer using franz-go with auto-commit disabled.
func NewConsumer(brokers []string, group, topic string, handler MessageHandler, logger *slog.Logger) (*Consumer, error) {
	if logger == nil {
		logger = slog.Default()
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	return &Consumer{
		client:  client,
		handler: handler,
		logger:  logger,
		topic:   topic,
		group:   group,
	}, nil
}

// Ping verifies broker connectivity at startup.
func (c *Consumer) Ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.client.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping kafka broker: %w", err)
	}
	return nil
}

// EnsureTopic creates the target topic if it does not already exist.
func (c *Consumer) EnsureTopic(ctx context.Context) error {
	admin := kadm.NewClient(c.client)
	ensureCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := admin.CreateTopics(ensureCtx, 1, 1, nil, c.topic)
	if err != nil {
		return fmt.Errorf("create topic %s: %w", c.topic, err)
	}
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

// Run polls and processes messages until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) {
	c.logger.Info("notification consumer started",
		slog.String("group", c.group),
		slog.String("topic", c.topic),
	)

	backoff := 200 * time.Millisecond
	const maxBackoff = 10 * time.Second

	for {
		if ctx.Err() != nil {
			c.logger.Info("notification consumer stopping")
			return
		}

		_, err := c.PollAndProcessOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.logger.Info("notification consumer stopping")
				return
			}
			c.logger.Warn("consumer poll/process error, backing off",
				slog.Duration("backoff", backoff),
				slog.String("error", err.Error()),
			)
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
	}
}

// PollAndProcessOnce fetches a batch of records, processes each sequentially, and manually commits
// offsets for successfully processed (or dead-lettered permanent failure) messages.
// If a transient error occurs, offsets from that record onward are NOT committed so Kafka redelivers them.
func (c *Consumer) PollAndProcessOnce(ctx context.Context) (int, error) {
	fetches := c.client.PollFetches(ctx)
	if errs := fetches.Errors(); len(errs) > 0 {
		for _, fe := range errs {
			if errors.Is(fe.Err, context.Canceled) {
				return 0, fe.Err
			}
			c.logger.Error("kafka fetch error",
				slog.String("topic", fe.Topic),
				slog.Int("partition", int(fe.Partition)),
				slog.String("error", fe.Err.Error()),
			)
		}
		return 0, errs[0].Err
	}

	var toCommit []*kgo.Record
	var transientErr error

	fetches.EachRecord(func(rec *kgo.Record) {
		if transientErr != nil {
			return
		}

		commit, err := c.processRecord(ctx, rec)
		if err != nil {
			transientErr = err
			return
		}
		if commit {
			toCommit = append(toCommit, rec)
		}
	})

	if len(toCommit) > 0 {
		// Commit processed records before returning so we minimize duplicate work on transient failure of a later record.
		commitCtx := context.Background()
		if err := c.client.CommitRecords(commitCtx, toCommit...); err != nil {
			return len(toCommit), fmt.Errorf("commit offsets: %w", err)
		}
	}

	if transientErr != nil {
		return len(toCommit), transientErr
	}
	return len(toCommit), nil
}

func (c *Consumer) processRecord(ctx context.Context, rec *kgo.Record) (bool, error) {
	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}

	err := c.handler.Handle(ctx, headers, rec.Value)
	if err == nil {
		return true, nil
	}

	if errors.Is(err, ErrPermanent) {
		// Dead-letter log permanent errors and commit offset so one malformed message never blocks the partition.
		c.logger.Error("dead-lettering malformed message",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.String("key", string(rec.Key)),
			slog.String("payload", string(rec.Value)),
			slog.String("error", err.Error()),
		)
		return true, nil
	}

	c.logger.Error("transient error processing message; offset will not be committed",
		slog.String("topic", rec.Topic),
		slog.Int("partition", int(rec.Partition)),
		slog.Int64("offset", rec.Offset),
		slog.String("key", string(rec.Key)),
		slog.String("error", err.Error()),
	)
	return false, err
}

// Close leaves the consumer group and releases underlying network resources.
func (c *Consumer) Close() {
	c.client.Close()
}
