package services

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testJWTSecret = "test-jwt-secret-key-at-least-32-characters"

func TestJWTTokenService_GenerateAndValidate(t *testing.T) {
	svc := NewJWTTokenService(testJWTSecret, time.Hour)
	userID := uuid.New()

	token, expiresAt, err := svc.GenerateToken(userID)
	require.NoError(t, err)
	assert.NotEmpty(t, token)
	assert.True(t, expiresAt.After(time.Now().UTC()))

	claims, err := svc.ValidateToken(token)
	require.NoError(t, err)
	assert.Equal(t, userID, claims.UserID)
}

func TestJWTTokenService_RejectsInvalidTokens(t *testing.T) {
	svc := NewJWTTokenService(testJWTSecret, time.Hour).(*jwtTokenService)
	userID := uuid.New()

	t.Run("expired token", func(t *testing.T) {
		expiredSvc := &jwtTokenService{
			secret: []byte(testJWTSecret),
			expiry: time.Minute,
			nowFn:  func() time.Time { return time.Now().UTC().Add(-2 * time.Hour) },
		}
		tok, _, err := expiredSvc.GenerateToken(userID)
		require.NoError(t, err)

		_, err = svc.ValidateToken(tok)
		require.ErrorIs(t, err, ErrUnauthorized)
	})

	t.Run("wrong secret", func(t *testing.T) {
		otherSvc := NewJWTTokenService("another-secret-key-at-least-32-characters", time.Hour)
		tok, _, err := otherSvc.GenerateToken(userID)
		require.NoError(t, err)

		_, err = svc.ValidateToken(tok)
		require.ErrorIs(t, err, ErrUnauthorized)
	})

	t.Run("unsigned alg none token", func(t *testing.T) {
		tok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
			Subject:   userID.String(),
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		})
		signed, err := tok.SignedString(jwt.UnsafeAllowNoneSignatureType)
		require.NoError(t, err)

		_, err = svc.ValidateToken(signed)
		require.ErrorIs(t, err, ErrUnauthorized)
	})

	t.Run("missing expiry claim", func(t *testing.T) {
		tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
			Subject: userID.String(),
		})
		signed, err := tok.SignedString([]byte(testJWTSecret))
		require.NoError(t, err)

		_, err = svc.ValidateToken(signed)
		require.ErrorIs(t, err, ErrUnauthorized)
	})

	t.Run("malformed token", func(t *testing.T) {
		_, err := svc.ValidateToken("not.a.jwt")
		require.ErrorIs(t, err, ErrUnauthorized)
	})
}
