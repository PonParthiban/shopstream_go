package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPort               = "8080"
	defaultGinMode            = "debug"
	defaultJWTExpiry          = 24 * time.Hour
	defaultRedpandaBrokers    = "localhost:19092"
	defaultOutboxPollInterval = 1 * time.Second
	defaultReadTimeout        = 10 * time.Second
	defaultWriteTimeout       = 10 * time.Second
	defaultIdleTimeout        = 60 * time.Second
	defaultShutdownTimeout    = 10 * time.Second
	minJWTSecretLength        = 32
)

// Config holds validated application configuration loaded from environment variables.
type Config struct {
	Port               string
	GinMode            string
	DatabaseURL        string
	RedpandaBrokers    []string
	OutboxPollInterval time.Duration
	JWTSecret          string
	JWTExpiry          time.Duration
	AuthDisabled       bool
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	IdleTimeout        time.Duration
	ShutdownTimeout    time.Duration
}

// Load reads environment variables, applies defaults, and validates all settings.
func Load() (Config, error) {
	cfg := Config{
		Port:    getEnvOrDefault("PORT", defaultPort),
		GinMode: getEnvOrDefault("GIN_MODE", defaultGinMode),
	}

	if err := validatePort(cfg.Port); err != nil {
		return Config{}, err
	}

	if err := validateGinMode(cfg.GinMode); err != nil {
		return Config{}, err
	}

	cfg.DatabaseURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if err := validateDatabaseURL(cfg.DatabaseURL); err != nil {
		return Config{}, err
	}

	var err error
	if cfg.RedpandaBrokers, err = parseBrokers(getEnvOrDefault("REDPANDA_BROKERS", defaultRedpandaBrokers)); err != nil {
		return Config{}, err
	}
	if cfg.OutboxPollInterval, err = parsePositiveDuration("OUTBOX_POLL_INTERVAL", defaultOutboxPollInterval); err != nil {
		return Config{}, err
	}

	cfg.JWTSecret = strings.TrimSpace(os.Getenv("JWT_SECRET"))
	if len(cfg.JWTSecret) < minJWTSecretLength {
		return Config{}, fmt.Errorf("JWT_SECRET is required and must be at least %d characters", minJWTSecretLength)
	}

	if cfg.JWTExpiry, err = parsePositiveDuration("JWT_EXPIRY", defaultJWTExpiry); err != nil {
		return Config{}, err
	}
	if cfg.AuthDisabled, err = parseBoolEnv("AUTH_DISABLED", false); err != nil {
		return Config{}, err
	}
	if cfg.ReadTimeout, err = parsePositiveDuration("READ_TIMEOUT", defaultReadTimeout); err != nil {
		return Config{}, err
	}
	if cfg.WriteTimeout, err = parsePositiveDuration("WRITE_TIMEOUT", defaultWriteTimeout); err != nil {
		return Config{}, err
	}
	if cfg.IdleTimeout, err = parsePositiveDuration("IDLE_TIMEOUT", defaultIdleTimeout); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = parsePositiveDuration("SHUTDOWN_TIMEOUT", defaultShutdownTimeout); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func getEnvOrDefault(key, fallback string) string {
	if val := strings.TrimSpace(os.Getenv(key)); val != "" {
		return val
	}
	return fallback
}

func validatePort(portStr string) error {
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("PORT must be a valid TCP port between 1 and 65535, got %q", portStr)
	}
	return nil
}

func validateGinMode(mode string) error {
	switch mode {
	case "debug", "release", "test":
		return nil
	default:
		return fmt.Errorf("GIN_MODE must be one of debug, release, test, got %q", mode)
	}
}

func validateDatabaseURL(raw string) error {
	if raw == "" {
		return errors.New("DATABASE_URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("DATABASE_URL is invalid: %w", err)
	}
	if parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
		return fmt.Errorf("DATABASE_URL must use postgres or postgresql scheme, got %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return errors.New("DATABASE_URL must include a host")
	}
	return nil
}

func parsePositiveDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid duration: %w", key, err)
	}
	if d <= 0 {
		return 0, errors.New(key + " must be greater than zero")
	}
	return d, nil
}

func parseBoolEnv(key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be a valid boolean: %w", key, err)
	}
	return val, nil
}

func parseBrokers(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return nil, errors.New("REDPANDA_BROKERS must not contain empty broker addresses")
		}
		brokers = append(brokers, trimmed)
	}
	if len(brokers) == 0 {
		return nil, errors.New("REDPANDA_BROKERS must contain at least one broker")
	}
	return brokers, nil
}
