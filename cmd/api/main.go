package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/config"
	"github.com/PonParthiban/shopstream-go/internal/handlers"
	"github.com/PonParthiban/shopstream-go/internal/middleware"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/outbox"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/internal/routes"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	if err := run(logger); err != nil {
		logger.Error("application exited with error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	gin.SetMode(cfg.GinMode)

	pool, err := repository.NewPGXPool(context.Background(), cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	logger.Info("connected to PostgreSQL")

	kafkaPublisher, err := outbox.NewKafkaPublisher(cfg.RedpandaBrokers)
	if err != nil {
		return err
	}
	defer kafkaPublisher.Close()

	if err := kafkaPublisher.Ping(context.Background()); err != nil {
		return err
	}
	if err := kafkaPublisher.EnsureTopic(context.Background(), outbox.TopicOrdersCreated); err != nil {
		return err
	}
	logger.Info("connected to Redpanda", slog.Any("brokers", cfg.RedpandaBrokers))

	productRepo := repository.NewPostgresProductRepository(pool)
	userRepo := repository.NewPostgresUserRepository(pool)
	orderRepo := repository.NewPostgresOrderRepository(pool)
	outboxRepo := repository.NewPostgresOutboxRepository(pool)
	notificationRepo := repository.NewPostgresNotificationRepository(pool)
	txManager := repository.NewPostgresTransactor(pool)

	if cfg.AuthDisabled {
		logger.Warn("⚠️  AUTH DISABLED — do not use in production", slog.String("dev_user_id", middleware.DevUserID))
		if err := seedDevUser(context.Background(), userRepo); err != nil {
			return err
		}
	}

	tokenService := services.NewJWTTokenService(cfg.JWTSecret, cfg.JWTExpiry)
	productService := services.NewProductService(productRepo)
	userService := services.NewUserService(userRepo, tokenService)
	orderService := services.NewOrderService(
		orderRepo,
		productRepo,
		services.WithOrderTransactor(txManager),
		services.WithOrderOutbox(outboxRepo),
	)
	inventoryService := services.NewInventoryService(productRepo)
	notificationService := services.NewNotificationService(notificationRepo)

	healthHandler := handlers.NewHealthHandler()
	productHandler := handlers.NewProductHandler(productService)
	userHandler := handlers.NewUserHandler(userService)
	orderHandler := handlers.NewOrderHandler(orderService)
	inventoryHandler := handlers.NewInventoryHandler(inventoryService)
	notificationHandler := handlers.NewNotificationHandler(notificationService)

	router := routes.SetupRouter(
		logger,
		tokenService,
		healthHandler,
		productHandler,
		userHandler,
		orderHandler,
		inventoryHandler,
		notificationHandler,
		routes.WithAuthDisabled(cfg.AuthDisabled),
	)

	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      router,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}

	serverErr := make(chan error, 1)
	go func() {
		logger.Info("starting ShopStream API server", slog.String("port", cfg.Port), slog.String("gin_mode", cfg.GinMode))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	relayWorker := outbox.NewRelayWorker(outboxRepo, kafkaPublisher, logger, cfg.OutboxPollInterval)
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		relayWorker.Run(workerCtx)
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-serverErr:
		cancelWorker()
		<-workerDone
		if err != nil {
			return err
		}
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	var shutdownErr error
	if err := srv.Shutdown(shutdownCtx); err != nil {
		shutdownErr = err
	}

	// Stop outbox polling and wait for any in-flight publish cycle before kafkaPublisher.Close() runs via defer.
	cancelWorker()
	select {
	case <-workerDone:
	case <-shutdownCtx.Done():
		logger.Warn("timed out waiting for outbox relay worker to stop")
	}

	if shutdownErr != nil {
		return shutdownErr
	}

	logger.Info("server stopped cleanly")
	return nil
}

func seedDevUser(ctx context.Context, userRepo repository.UserRepository) error {
	devID, err := uuid.Parse(middleware.DevUserID)
	if err != nil {
		return err
	}
	if _, err := userRepo.GetByID(ctx, devID); err == nil {
		return nil
	}
	hash, err := bcrypt.GenerateFromPassword([]byte("dev-only-unused-password"), bcrypt.MinCost)
	if err != nil {
		return err
	}
	err = userRepo.Create(ctx, &models.User{
		ID:           devID,
		Name:         "Dev User",
		Email:        "dev@local.test",
		PasswordHash: string(hash),
		CreatedAt:    time.Now().UTC(),
	})
	if errors.Is(err, repository.ErrConflict) {
		return nil
	}
	return err
}
