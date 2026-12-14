package config

import (
	"os"
	"strings"
	"time"
)

const (
	defaultNotifierGroup = "shopstream-notifications"
	defaultNotifierTopic = "shopstream.orders.created"
)

// NotifierConfig holds configuration required by the standalone notifier consumer service.
type NotifierConfig struct {
	DatabaseURL     string
	RedpandaBrokers []string
	ConsumerGroup   string
	Topic           string
	ShutdownTimeout time.Duration
}

// LoadNotifier reads and validates environment variables for the notifier service.
func LoadNotifier() (NotifierConfig, error) {
	cfg := NotifierConfig{
		DatabaseURL:   strings.TrimSpace(os.Getenv("DATABASE_URL")),
		ConsumerGroup: getEnvOrDefault("NOTIFIER_CONSUMER_GROUP", defaultNotifierGroup),
		Topic:         getEnvOrDefault("NOTIFIER_TOPIC", defaultNotifierTopic),
	}

	if err := validateDatabaseURL(cfg.DatabaseURL); err != nil {
		return NotifierConfig{}, err
	}

	var err error
	if cfg.RedpandaBrokers, err = parseBrokers(getEnvOrDefault("REDPANDA_BROKERS", defaultRedpandaBrokers)); err != nil {
		return NotifierConfig{}, err
	}
	if cfg.ShutdownTimeout, err = parsePositiveDuration("SHUTDOWN_TIMEOUT", defaultShutdownTimeout); err != nil {
		return NotifierConfig{}, err
	}

	return cfg, nil
}
