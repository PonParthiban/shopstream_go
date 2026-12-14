package middleware

import (
	"net/http"
	"strings"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const (
	contextUserIDKey     = "auth_user_id"
	contextAuthClaimsKey = "auth_claims"

	// DevUserID is the fixed dummy user UUID injected when AUTH_DISABLED=true in local development.
	DevUserID = "00000000-0000-0000-0000-000000000001"
)

var devUserUUID = uuid.MustParse(DevUserID)

type authOptions struct {
	authDisabled bool
}

// AuthOption configures optional behavior of the Auth middleware.
type AuthOption func(*authOptions)

// WithAuthDisabled bypasses JWT verification and injects DevUserID into context.
// Intended for local testing only; never enable in production.
func WithAuthDisabled(disabled bool) AuthOption {
	return func(o *authOptions) {
		o.authDisabled = disabled
	}
}

// Auth validates Bearer JWT tokens and attaches the authenticated user's identity to the Gin context.
// Claims are also stored under contextAuthClaimsKey so future role-based authorization middleware
// can inspect roles without changing token extraction.
func Auth(tokenService services.TokenService, opts ...AuthOption) gin.HandlerFunc {
	var cfg authOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(c *gin.Context) {
		if cfg.authDisabled {
			c.Set(contextUserIDKey, devUserUUID)
			c.Set(contextAuthClaimsKey, services.AuthClaims{UserID: devUserUUID})
			c.Next()
			return
		}

		tokenString, ok := extractBearerToken(c.GetHeader("Authorization"))
		if !ok {
			abortUnauthorized(c, "missing or invalid authorization header")
			return
		}

		claims, err := tokenService.ValidateToken(tokenString)
		if err != nil {
			abortUnauthorized(c, "invalid or expired token")
			return
		}

		c.Set(contextUserIDKey, claims.UserID)
		c.Set(contextAuthClaimsKey, claims)
		c.Next()
	}
}

// UserIDFromContext retrieves the authenticated user UUID set by Auth middleware.
func UserIDFromContext(c *gin.Context) (uuid.UUID, bool) {
	val, exists := c.Get(contextUserIDKey)
	if !exists {
		return uuid.Nil, false
	}
	userID, ok := val.(uuid.UUID)
	if !ok || userID == uuid.Nil {
		return uuid.Nil, false
	}
	return userID, true
}

func extractBearerToken(header string) (string, bool) {
	if header == "" {
		return "", false
	}
	parts := strings.SplitN(header, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", false
	}
	token := strings.TrimSpace(parts[1])
	if token == "" {
		return "", false
	}
	return token, true
}

func abortUnauthorized(c *gin.Context, message string) {
	c.AbortWithStatusJSON(http.StatusUnauthorized, models.ErrorResponse{
		Success: false,
		Error: models.ErrorBody{
			Code:    "UNAUTHORIZED",
			Message: message,
		},
	})
}
