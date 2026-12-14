package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/PonParthiban/shopstream-go/internal/analytics"
	"github.com/PonParthiban/shopstream-go/internal/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	if err := run(logger); err != nil {
		logger.Error("analytics service exited with error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.LoadAnalytics()
	if err != nil {
		return err
	}

	writer, err := analytics.NewClickHouseWriter(
		cfg.ClickHouseAddr,
		cfg.ClickHouseDatabase,
		cfg.ClickHouseUser,
		cfg.ClickHousePassword,
	)
	if err != nil {
		return err
	}
	defer func() { _ = writer.Close() }()

	if err := writer.Ping(context.Background()); err != nil {
		return err
	}
	if err := writer.EnsureSchema(context.Background()); err != nil {
		return err
	}
	logger.Info("analytics connected to ClickHouse",
		slog.String("addr", cfg.ClickHouseAddr),
		slog.String("database", cfg.ClickHouseDatabase),
	)

	consumer, err := analytics.NewConsumer(
		cfg.RedpandaBrokers,
		cfg.ConsumerGroup,
		cfg.Topic,
		writer,
		cfg.BatchSize,
		cfg.BatchInterval,
		logger,
	)
	if err != nil {
		return err
	}
	defer consumer.Close()

	if err := consumer.Ping(context.Background()); err != nil {
		return err
	}
	if err := consumer.EnsureTopic(context.Background()); err != nil {
		return err
	}
	logger.Info("analytics connected to Redpanda",
		slog.Any("brokers", cfg.RedpandaBrokers),
		slog.String("group", cfg.ConsumerGroup),
		slog.String("topic", cfg.Topic),
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(ctx)
	}()

	<-ctx.Done()
	logger.Info("analytics shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	select {
	case <-done:
	case <-shutdownCtx.Done():
		logger.Warn("timed out waiting for analytics consumer batch flush during shutdown")
	}

	logger.Info("analytics service stopped cleanly")
	return nil
}
