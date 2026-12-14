package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_AuthDisabled(t *testing.T) {
	t.Run("defaults to false", func(t *testing.T) {
		t.Setenv("JWT_SECRET", validSecret)
		t.Setenv("DATABASE_URL", validDatabaseURL)
		t.Setenv("AUTH_DISABLED", "")

		cfg, err := Load()
		require.NoError(t, err)
		assert.False(t, cfg.AuthDisabled)
	})

	t.Run("enabled when true", func(t *testing.T) {
		t.Setenv("JWT_SECRET", validSecret)
		t.Setenv("DATABASE_URL", validDatabaseURL)
		t.Setenv("AUTH_DISABLED", "true")

		cfg, err := Load()
		require.NoError(t, err)
		assert.True(t, cfg.AuthDisabled)
	})

	t.Run("invalid boolean returns error", func(t *testing.T) {
		t.Setenv("JWT_SECRET", validSecret)
		t.Setenv("DATABASE_URL", validDatabaseURL)
		t.Setenv("AUTH_DISABLED", "not-a-bool")

		_, err := Load()
		require.Error(t, err)
	})
}
