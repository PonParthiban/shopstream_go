package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const TopicOrdersCreated = "shopstream.orders.created"

// EventPublisher abstracts Kafka/Redpanda event publishing for testability and decoupling.
type EventPublisher interface {
	Publish(ctx context.Context, topic, key string, value []byte, headers map[string]string) error
	Ping(ctx context.Context) error
	EnsureTopic(ctx context.Context, topic string) error
	Close()
}

// KafkaPublisher publishes outbox events to Redpanda/Kafka using franz-go.
type KafkaPublisher struct {
	client *kgo.Client
}

// NewKafkaPublisher constructs a KafkaPublisher connected to the configured seed brokers.
func NewKafkaPublisher(brokers []string) (*KafkaPublisher, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return &KafkaPublisher{client: client}, nil
}

// Ping verifies broker connectivity at startup.
func (p *KafkaPublisher) Ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.client.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping kafka broker: %w", err)
	}
	return nil
}

// EnsureTopic creates the topic if it does not already exist.
func (p *KafkaPublisher) EnsureTopic(ctx context.Context, topic string) error {
	admin := kadm.NewClient(p.client)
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

// Publish synchronously sends one message keyed by aggregate ID to preserve partition ordering.
func (p *KafkaPublisher) Publish(ctx context.Context, topic, key string, value []byte, headers map[string]string) error {
	kgoHeaders := make([]kgo.RecordHeader, 0, len(headers))
	for k, v := range headers {
		kgoHeaders = append(kgoHeaders, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}

	record := &kgo.Record{
		Topic:   topic,
		Key:     []byte(key),
		Value:   value,
		Headers: kgoHeaders,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce record to %s: %w", topic, err)
	}
	return nil
}

// Close flushes pending records and closes the underlying franz-go client.
func (p *KafkaPublisher) Close() {
	p.client.Close()
}
