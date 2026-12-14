package services

import (
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

// AuthClaims represents verified claims extracted from an access token.
// Role can be added here in a future phase without changing the middleware contract.
type AuthClaims struct {
	UserID uuid.UUID
}

// TokenService issues and validates signed JWT access tokens.
type TokenService interface {
	GenerateToken(userID uuid.UUID) (token string, expiresAt time.Time, err error)
	ValidateToken(tokenString string) (AuthClaims, error)
}

type jwtCustomClaims struct {
	jwt.RegisteredClaims
}

type jwtTokenService struct {
	secret []byte
	expiry time.Duration
	nowFn  func() time.Time
}

// NewJWTTokenService constructs an HS256 JWT TokenService.
func NewJWTTokenService(secret string, expiry time.Duration) TokenService {
	return &jwtTokenService{
		secret: []byte(secret),
		expiry: expiry,
		nowFn:  func() time.Time { return time.Now().UTC() },
	}
}

func (s *jwtTokenService) GenerateToken(userID uuid.UUID) (string, time.Time, error) {
	now := s.nowFn()
	expiresAt := now.Add(s.expiry)

	claims := jwtCustomClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID.String(),
			ID:        uuid.NewString(),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(expiresAt),
		},
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := token.SignedString(s.secret)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign token: %w", err)
	}
	return signed, expiresAt, nil
}

func (s *jwtTokenService) ValidateToken(tokenString string) (AuthClaims, error) {
	if tokenString == "" {
		return AuthClaims{}, NewUnauthorizedError("missing authentication token")
	}

	var claims jwtCustomClaims
	parsed, err := jwt.ParseWithClaims(
		tokenString,
		&claims,
		func(token *jwt.Token) (any, error) {
			return s.secret, nil
		},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(s.nowFn),
	)
	if err != nil || !parsed.Valid {
		return AuthClaims{}, NewUnauthorizedError("invalid or expired token")
	}

	userID, err := uuid.Parse(claims.Subject)
	if err != nil || userID == uuid.Nil {
		return AuthClaims{}, NewUnauthorizedError("invalid token subject")
	}

	return AuthClaims{UserID: userID}, nil
}
