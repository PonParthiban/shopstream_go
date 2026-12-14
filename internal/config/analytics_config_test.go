package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadAnalytics(t *testing.T) {
	t.Run("defaults without requiring Postgres or JWT_SECRET", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "")
		t.Setenv("JWT_SECRET", "")
		t.Setenv("PORT", "")
		t.Setenv("REDPANDA_BROKERS", "")
		t.Setenv("CLICKHOUSE_ADDR", "")
		t.Setenv("CLICKHOUSE_DB", "")
		t.Setenv("ANALYTICS_BATCH_SIZE", "")
		t.Setenv("ANALYTICS_BATCH_INTERVAL", "")

		cfg, err := LoadAnalytics()
		require.NoError(t, err)
		assert.Equal(t, []string{"localhost:19092"}, cfg.RedpandaBrokers)
		assert.Equal(t, "shopstream-analytics", cfg.ConsumerGroup)
		assert.Equal(t, "shopstream.orders.created", cfg.Topic)
		assert.Equal(t, "localhost:19000", cfg.ClickHouseAddr)
		assert.Equal(t, "shopstream_analytics", cfg.ClickHouseDatabase)
		assert.Equal(t, 100, cfg.BatchSize)
		assert.Equal(t, 2*time.Second, cfg.BatchInterval)
	})

	t.Run("invalid batch size fails", func(t *testing.T) {
		t.Setenv("ANALYTICS_BATCH_SIZE", "0")
		_, err := LoadAnalytics()
		require.Error(t, err)
	})
}
