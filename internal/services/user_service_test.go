package services

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func newTestUserService() UserService {
	repo := repository.NewInMemoryUserRepository()
	tokens := NewJWTTokenService(testJWTSecret, time.Hour)
	svc := NewUserService(repo, tokens).(*userService)
	svc.bcryptCost = bcrypt.MinCost
	return svc
}

func TestUserService_RegisterValidation(t *testing.T) {
	svc := newTestUserService()
	ctx := context.Background()

	tests := []struct {
		name    string
		req     models.RegisterUserRequest
		wantErr error
	}{
		{
			name: "missing name",
			req: models.RegisterUserRequest{
				Name:     "   ",
				Email:    "user@example.com",
				Password: "password123",
			},
			wantErr: ErrValidation,
		},
		{
			name: "invalid email",
			req: models.RegisterUserRequest{
				Name:     "Alice",
				Email:    "not-an-email",
				Password: "password123",
			},
			wantErr: ErrValidation,
		},
		{
			name: "display name email rejected",
			req: models.RegisterUserRequest{
				Name:     "Alice",
				Email:    "Alice <alice@example.com>",
				Password: "password123",
			},
			wantErr: ErrValidation,
		},
		{
			name: "short password",
			req: models.RegisterUserRequest{
				Name:     "Alice",
				Email:    "alice@example.com",
				Password: "short",
			},
			wantErr: ErrValidation,
		},
		{
			name: "password exceeds bcrypt 72 bytes",
			req: models.RegisterUserRequest{
				Name:     "Alice",
				Email:    "alice@example.com",
				Password: strings.Repeat("a", 73),
			},
			wantErr: ErrValidation,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.Register(ctx, tc.req)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestUserService_RegisterLoginAndProfile(t *testing.T) {
	svc := newTestUserService()
	ctx := context.Background()

	user, err := svc.Register(ctx, models.RegisterUserRequest{
		Name:     "  Alice Smith ",
		Email:    "  Alice.Smith@Example.COM ",
		Password: "strongpassword123",
	})
	require.NoError(t, err)
	assert.NotEqual(t, uuid.Nil, user.ID)
	assert.Equal(t, "Alice Smith", user.Name)
	assert.Equal(t, "alice.smith@example.com", user.Email)
	assert.NotEmpty(t, user.PasswordHash)
	assert.NoError(t, bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte("strongpassword123")))

	// Ensure PasswordHash is never serialized to JSON
	rawJSON, err := json.Marshal(user)
	require.NoError(t, err)
	assert.NotContains(t, string(rawJSON), "password_hash")
	assert.NotContains(t, string(rawJSON), user.PasswordHash)

	// Duplicate email with different casing returns ErrConflict
	_, err = svc.Register(ctx, models.RegisterUserRequest{
		Name:     "Other",
		Email:    "alice.smith@example.com",
		Password: "strongpassword123",
	})
	require.ErrorIs(t, err, ErrConflict)

	// Login succeeds with normalized email
	loginResp, err := svc.Login(ctx, models.LoginRequest{
		Email:    "ALICE.SMITH@example.com",
		Password: "strongpassword123",
	})
	require.NoError(t, err)
	assert.NotEmpty(t, loginResp.Token)
	assert.Equal(t, user.ID, loginResp.User.ID)

	// Unknown email and wrong password both return generic "invalid credentials"
	_, errUnknown := svc.Login(ctx, models.LoginRequest{
		Email:    "unknown@example.com",
		Password: "strongpassword123",
	})
	_, errWrongPass := svc.Login(ctx, models.LoginRequest{
		Email:    "alice.smith@example.com",
		Password: "wrongpassword",
	})
	require.ErrorIs(t, errUnknown, ErrUnauthorized)
	require.ErrorIs(t, errWrongPass, ErrUnauthorized)
	assert.Equal(t, "invalid credentials", errUnknown.Error())
	assert.Equal(t, "invalid credentials", errWrongPass.Error())

	// GetByID
	fetched, err := svc.GetByID(ctx, user.ID)
	require.NoError(t, err)
	assert.Equal(t, user.Email, fetched.Email)

	_, err = svc.GetByID(ctx, uuid.New())
	require.ErrorIs(t, err, ErrNotFound)
}
