package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	validSecret      = "super-secret-jwt-key-with-at-least-32-chars"
	validDatabaseURL = "postgres://shopstream:shopstream_dev_password@localhost:5432/shopstream?sslmode=disable"
)

func TestLoad_Defaults(t *testing.T) {
	t.Setenv("JWT_SECRET", validSecret)
	t.Setenv("DATABASE_URL", validDatabaseURL)
	t.Setenv("PORT", "")
	t.Setenv("GIN_MODE", "")
	t.Setenv("REDPANDA_BROKERS", "")
	t.Setenv("OUTBOX_POLL_INTERVAL", "")
	t.Setenv("JWT_EXPIRY", "")
	t.Setenv("READ_TIMEOUT", "")
	t.Setenv("WRITE_TIMEOUT", "")
	t.Setenv("IDLE_TIMEOUT", "")
	t.Setenv("SHUTDOWN_TIMEOUT", "")

	cfg, err := Load()
	require.NoError(t, err)
	assert.Equal(t, "8080", cfg.Port)
	assert.Equal(t, "debug", cfg.GinMode)
	assert.Equal(t, validDatabaseURL, cfg.DatabaseURL)
	assert.Equal(t, []string{"localhost:19092"}, cfg.RedpandaBrokers)
	assert.Equal(t, 1*time.Second, cfg.OutboxPollInterval)
	assert.Equal(t, validSecret, cfg.JWTSecret)
	assert.Equal(t, 24*time.Hour, cfg.JWTExpiry)
	assert.Equal(t, 10*time.Second, cfg.ReadTimeout)
	assert.Equal(t, 10*time.Second, cfg.WriteTimeout)
	assert.Equal(t, 60*time.Second, cfg.IdleTimeout)
	assert.Equal(t, 10*time.Second, cfg.ShutdownTimeout)
}

func TestLoad_CustomValues(t *testing.T) {
	t.Setenv("JWT_SECRET", validSecret)
	t.Setenv("DATABASE_URL", validDatabaseURL)
	t.Setenv("REDPANDA_BROKERS", "broker1:19092, broker2:19092")
	t.Setenv("OUTBOX_POLL_INTERVAL", "500ms")
	t.Setenv("PORT", "9090")
	t.Setenv("GIN_MODE", "release")
	t.Setenv("JWT_EXPIRY", "2h")
	t.Setenv("READ_TIMEOUT", "5s")
	t.Setenv("WRITE_TIMEOUT", "15s")
	t.Setenv("IDLE_TIMEOUT", "30s")
	t.Setenv("SHUTDOWN_TIMEOUT", "20s")

	cfg, err := Load()
	require.NoError(t, err)
	assert.Equal(t, "9090", cfg.Port)
	assert.Equal(t, "release", cfg.GinMode)
	assert.Equal(t, []string{"broker1:19092", "broker2:19092"}, cfg.RedpandaBrokers)
	assert.Equal(t, 500*time.Millisecond, cfg.OutboxPollInterval)
	assert.Equal(t, 2*time.Hour, cfg.JWTExpiry)
	assert.Equal(t, 5*time.Second, cfg.ReadTimeout)
	assert.Equal(t, 15*time.Second, cfg.WriteTimeout)
	assert.Equal(t, 30*time.Second, cfg.IdleTimeout)
	assert.Equal(t, 20*time.Second, cfg.ShutdownTimeout)
}

func TestLoad_ValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "missing database url",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": ""},
		},
		{
			name: "invalid database url scheme",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": "mysql://localhost:3306/shopstream"},
		},
		{
			name: "database url missing host",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": "postgres:///shopstream"},
		},
		{
			name: "missing jwt secret",
			env:  map[string]string{"JWT_SECRET": "", "DATABASE_URL": validDatabaseURL},
		},
		{
			name: "short jwt secret",
			env:  map[string]string{"JWT_SECRET": "too-short", "DATABASE_URL": validDatabaseURL},
		},
		{
			name: "non-numeric port",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "PORT": "abc"},
		},
		{
			name: "out of range port",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "PORT": "70000"},
		},
		{
			name: "invalid gin mode",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "GIN_MODE": "production"},
		},
		{
			name: "invalid redpanda brokers",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "REDPANDA_BROKERS": "localhost:19092, "},
		},
		{
			name: "invalid outbox poll interval",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "OUTBOX_POLL_INTERVAL": "0s"},
		},
		{
			name: "invalid jwt expiry",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "JWT_EXPIRY": "not-a-duration"},
		},
		{
			name: "non-positive jwt expiry",
			env:  map[string]string{"JWT_SECRET": validSecret, "DATABASE_URL": validDatabaseURL, "JWT_EXPIRY": "-1h"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := Load()
			require.Error(t, err)
		})
	}
}
