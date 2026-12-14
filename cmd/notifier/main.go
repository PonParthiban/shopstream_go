package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/PonParthiban/shopstream-go/internal/config"
	"github.com/PonParthiban/shopstream-go/internal/notifier"
	"github.com/PonParthiban/shopstream-go/internal/repository"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	if err := run(logger); err != nil {
		logger.Error("notifier service exited with error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.LoadNotifier()
	if err != nil {
		return err
	}

	pool, err := repository.NewPGXPool(context.Background(), cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	logger.Info("notifier connected to PostgreSQL")

	dedupRepo := notifier.NewPostgresDedupRepository(pool)
	notificationRepo := repository.NewPostgresNotificationRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)
	logNotifier := notifier.NewLogNotifier(logger)
	handler := notifier.NewOrderCreatedHandler(dedupRepo, notificationRepo, txManager, logNotifier, logger)

	consumer, err := notifier.NewConsumer(cfg.RedpandaBrokers, cfg.ConsumerGroup, cfg.Topic, handler, logger)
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
	logger.Info("notifier connected to Redpanda",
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
	logger.Info("notifier shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	select {
	case <-done:
	case <-shutdownCtx.Done():
		logger.Warn("timed out waiting for in-flight message processing during shutdown")
	}

	logger.Info("notifier stopped cleanly")
	return nil
}
