package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultAnalyticsGroup      = "shopstream-analytics"
	defaultAnalyticsTopic      = "shopstream.orders.created"
	defaultClickHouseAddr      = "localhost:19000"
	defaultClickHouseDB        = "shopstream_analytics"
	defaultClickHouseUser      = "shopstream"
	defaultClickHousePassword  = "shopstream_dev_password"
	defaultAnalyticsBatchSize  = 100
	defaultAnalyticsBatchInter = 2 * time.Second
)

// AnalyticsConfig holds configuration required by the standalone ClickHouse analytics consumer.
type AnalyticsConfig struct {
	RedpandaBrokers    []string
	ConsumerGroup      string
	Topic              string
	ClickHouseAddr     string
	ClickHouseDatabase string
	ClickHouseUser     string
	ClickHousePassword string
	BatchSize          int
	BatchInterval      time.Duration
	ShutdownTimeout    time.Duration
}

// LoadAnalytics reads and validates environment variables for cmd/analytics.
// It intentionally does not require DATABASE_URL, JWT_SECRET, or PORT.
func LoadAnalytics() (AnalyticsConfig, error) {
	cfg := AnalyticsConfig{
		ConsumerGroup:      getEnvOrDefault("ANALYTICS_CONSUMER_GROUP", defaultAnalyticsGroup),
		Topic:              getEnvOrDefault("ANALYTICS_TOPIC", defaultAnalyticsTopic),
		ClickHouseAddr:     getEnvOrDefault("CLICKHOUSE_ADDR", defaultClickHouseAddr),
		ClickHouseDatabase: getEnvOrDefault("CLICKHOUSE_DB", defaultClickHouseDB),
		ClickHouseUser:     getEnvOrDefault("CLICKHOUSE_USER", defaultClickHouseUser),
		ClickHousePassword: getEnvOrDefault("CLICKHOUSE_PASSWORD", defaultClickHousePassword),
	}

	var err error
	if cfg.RedpandaBrokers, err = parseBrokers(getEnvOrDefault("REDPANDA_BROKERS", defaultRedpandaBrokers)); err != nil {
		return AnalyticsConfig{}, err
	}
	if cfg.BatchSize, err = parsePositiveInt("ANALYTICS_BATCH_SIZE", defaultAnalyticsBatchSize); err != nil {
		return AnalyticsConfig{}, err
	}
	if cfg.BatchInterval, err = parsePositiveDuration("ANALYTICS_BATCH_INTERVAL", defaultAnalyticsBatchInter); err != nil {
		return AnalyticsConfig{}, err
	}
	if cfg.ShutdownTimeout, err = parsePositiveDuration("SHUTDOWN_TIMEOUT", defaultShutdownTimeout); err != nil {
		return AnalyticsConfig{}, err
	}

	return cfg, nil
}

func parsePositiveInt(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := strconv.Atoi(raw)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}
	return val, nil
}
