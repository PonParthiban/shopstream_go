package services

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

const (
	minUserNameLen = 1
	maxUserNameLen = 100
	minPasswordLen = 8
	maxPasswordLen = 72 // bcrypt truncates/errors beyond 72 bytes
)

// UserService defines business operations for user registration, login, and profile retrieval.
type UserService interface {
	Register(ctx context.Context, req models.RegisterUserRequest) (*models.User, error)
	Login(ctx context.Context, req models.LoginRequest) (*models.LoginResponse, error)
	GetByID(ctx context.Context, id uuid.UUID) (*models.User, error)
}

type userService struct {
	repo         repository.UserRepository
	tokenService TokenService
	bcryptCost   int
}

// NewUserService constructs a UserService with bcrypt hashing and JWT issuance.
func NewUserService(repo repository.UserRepository, tokenService TokenService) UserService {
	return &userService{
		repo:         repo,
		tokenService: tokenService,
		bcryptCost:   bcrypt.DefaultCost,
	}
}

func (s *userService) Register(ctx context.Context, req models.RegisterUserRequest) (*models.User, error) {
	name := strings.TrimSpace(req.Name)
	nameLen := utf8.RuneCountInString(name)
	if nameLen < minUserNameLen || nameLen > maxUserNameLen {
		return nil, NewValidationError(
			fmt.Sprintf("name is required and must be between %d and %d characters", minUserNameLen, maxUserNameLen),
		)
	}

	email, err := normalizeAndValidateEmail(req.Email)
	if err != nil {
		return nil, err
	}

	if err := validatePassword(req.Password); err != nil {
		return nil, err
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), s.bcryptCost)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}

	user := &models.User{
		ID:           uuid.New(),
		Name:         name,
		Email:        email,
		PasswordHash: string(hash),
		CreatedAt:    time.Now().UTC(),
	}

	if err := s.repo.Create(ctx, user); err != nil {
		if errors.Is(err, repository.ErrConflict) {
			return nil, NewConflictError("CONFLICT", "email is already registered")
		}
		return nil, err
	}

	return user, nil
}

func (s *userService) Login(ctx context.Context, req models.LoginRequest) (*models.LoginResponse, error) {
	email, err := normalizeAndValidateEmail(req.Email)
	if err != nil {
		return nil, err
	}

	if req.Password == "" {
		return nil, NewValidationError("password is required")
	}

	user, err := s.repo.GetByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewUnauthorizedError("invalid credentials")
		}
		return nil, err
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.Password)); err != nil {
		return nil, NewUnauthorizedError("invalid credentials")
	}

	token, expiresAt, err := s.tokenService.GenerateToken(user.ID)
	if err != nil {
		return nil, err
	}

	return &models.LoginResponse{
		Token:     token,
		ExpiresAt: expiresAt,
		User:      *user,
	}, nil
}

func (s *userService) GetByID(ctx context.Context, id uuid.UUID) (*models.User, error) {
	user, err := s.repo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, NewNotFoundError("user not found")
		}
		return nil, err
	}
	return user, nil
}

func normalizeAndValidateEmail(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" {
		return "", NewValidationError("email is required")
	}

	parsed, err := mail.ParseAddress(normalized)
	if err != nil || parsed.Address != normalized {
		return "", NewValidationError("email must be a valid email address")
	}

	atIdx := strings.IndexByte(normalized, '@')
	if atIdx <= 0 || atIdx >= len(normalized)-1 {
		return "", NewValidationError("email must be a valid email address")
	}
	domain := normalized[atIdx+1:]
	if !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return "", NewValidationError("email must be a valid email address")
	}

	return normalized, nil
}

func validatePassword(password string) error {
	if len(password) < minPasswordLen {
		return NewValidationError(fmt.Sprintf("password must be at least %d characters", minPasswordLen))
	}
	if len(password) > maxPasswordLen {
		return NewValidationError(fmt.Sprintf("password must not exceed %d bytes", maxPasswordLen))
	}
	return nil
}
