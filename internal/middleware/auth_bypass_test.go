package middleware

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAuthMiddleware_BypassWhenAuthDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tokenSvc := services.NewJWTTokenService(testMiddlewareSecret, time.Hour)

	router := gin.New()
	router.GET("/protected", Auth(tokenSvc, WithAuthDisabled(true)), func(c *gin.Context) {
		uid, ok := UserIDFromContext(c)
		if !ok {
			c.Status(http.StatusInternalServerError)
			return
		}
		c.JSON(http.StatusOK, gin.H{"user_id": uid.String()})
	})

	req := httptest.NewRequest(http.MethodGet, "/protected", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)

	var body map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, DevUserID, body["user_id"])
}
