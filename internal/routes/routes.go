package routes

import (
	"log/slog"
	"net/http"

	"github.com/PonParthiban/shopstream-go/internal/handlers"
	"github.com/PonParthiban/shopstream-go/internal/middleware"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
)

type routerOptions struct {
	authDisabled bool
}

// RouterOption configures optional router behavior.
type RouterOption func(*routerOptions)

// WithAuthDisabled configures the router to bypass JWT validation on protected routes.
// Intended for local development/testing only.
func WithAuthDisabled(disabled bool) RouterOption {
	return func(o *routerOptions) {
		o.authDisabled = disabled
	}
}

// SetupRouter configures the Gin engine, global middleware, fallback handlers, and API route groups.
func SetupRouter(
	logger *slog.Logger,
	tokenService services.TokenService,
	healthHandler *handlers.HealthHandler,
	productHandler *handlers.ProductHandler,
	userHandler *handlers.UserHandler,
	orderHandler *handlers.OrderHandler,
	inventoryHandler *handlers.InventoryHandler,
	notificationHandler *handlers.NotificationHandler,
	opts ...RouterOption,
) *gin.Engine {
	var cfg routerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	router := gin.New()
	router.HandleMethodNotAllowed = true

	router.Use(
		middleware.Recovery(logger),
		middleware.RequestLogger(logger),
	)

	router.NoRoute(func(c *gin.Context) {
		handlers.RespondError(c, http.StatusNotFound, "NOT_FOUND", "route not found")
	})
	router.NoMethod(func(c *gin.Context) {
		handlers.RespondError(c, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
	})

	router.GET("/", healthHandler.Root)
	router.GET("/health", healthHandler.Health)

	authRequired := middleware.Auth(tokenService, middleware.WithAuthDisabled(cfg.authDisabled))

	api := router.Group("/api")
	{
		users := api.Group("/users")
		{
			users.POST("/register", userHandler.Register)
			users.POST("/login", userHandler.Login)
			users.GET("/me", authRequired, userHandler.Me)
		}

		products := api.Group("/products")
		{
			products.GET("", productHandler.List)
			products.GET("/:id", productHandler.GetByID)
			products.POST("", authRequired, productHandler.Create)
			products.PUT("/:id", authRequired, productHandler.Update)
			products.DELETE("/:id", authRequired, productHandler.Delete)
		}

		orders := api.Group("/orders")
		orders.Use(authRequired)
		{
			orders.POST("", orderHandler.Create)
			orders.GET("", orderHandler.List)
			orders.GET("/:id", orderHandler.GetByID)
			orders.POST("/:id/pay", orderHandler.Pay)
			orders.POST("/:id/ship", orderHandler.Ship)
			orders.POST("/:id/cancel", orderHandler.Cancel)
		}

		inventory := api.Group("/inventory")
		inventory.Use(authRequired)
		{
			inventory.GET("/:product_id", inventoryHandler.GetByProductID)
			inventory.PATCH("/:product_id", inventoryHandler.SetStock)
		}

		notifications := api.Group("/notifications")
		notifications.Use(authRequired)
		{
			notifications.GET("", notificationHandler.List)
		}
	}

	return router
}
