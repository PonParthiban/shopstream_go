package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadNotifier(t *testing.T) {
	t.Run("defaults without requiring JWT_SECRET or PORT", func(t *testing.T) {
		t.Setenv("JWT_SECRET", "")
		t.Setenv("PORT", "")
		t.Setenv("DATABASE_URL", validDatabaseURL)
		t.Setenv("REDPANDA_BROKERS", "")
		t.Setenv("NOTIFIER_CONSUMER_GROUP", "")
		t.Setenv("NOTIFIER_TOPIC", "")
		t.Setenv("SHUTDOWN_TIMEOUT", "")

		cfg, err := LoadNotifier()
		require.NoError(t, err)
		assert.Equal(t, validDatabaseURL, cfg.DatabaseURL)
		assert.Equal(t, []string{"localhost:19092"}, cfg.RedpandaBrokers)
		assert.Equal(t, "shopstream-notifications", cfg.ConsumerGroup)
		assert.Equal(t, "shopstream.orders.created", cfg.Topic)
		assert.Equal(t, 10*time.Second, cfg.ShutdownTimeout)
	})

	t.Run("missing DATABASE_URL fails", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "")
		_, err := LoadNotifier()
		require.Error(t, err)
	})
}
