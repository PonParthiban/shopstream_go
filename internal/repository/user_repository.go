package repository

import (
	"context"
	"strings"
	"sync"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
)

// UserRepository defines persistence operations for user accounts.
// All methods accept context.Context as the first parameter for PostgreSQL compatibility.
type UserRepository interface {
	Create(ctx context.Context, user *models.User) error
	GetByID(ctx context.Context, id uuid.UUID) (*models.User, error)
	GetByEmail(ctx context.Context, email string) (*models.User, error)
}

// InMemoryUserRepository is a goroutine-safe in-memory implementation of UserRepository.
type InMemoryUserRepository struct {
	mu      sync.RWMutex
	users   map[uuid.UUID]models.User
	byEmail map[string]uuid.UUID
}

// NewInMemoryUserRepository creates a ready-to-use in-memory user repository.
func NewInMemoryUserRepository() *InMemoryUserRepository {
	return &InMemoryUserRepository{
		users:   make(map[uuid.UUID]models.User),
		byEmail: make(map[string]uuid.UUID),
	}
}

func (r *InMemoryUserRepository) Create(ctx context.Context, user *models.User) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	normalizedEmail := normalizeRepoEmail(user.Email)

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.users[user.ID]; exists {
		return ErrConflict
	}
	if _, exists := r.byEmail[normalizedEmail]; exists {
		return ErrConflict
	}

	stored := *user
	stored.Email = normalizedEmail
	r.users[stored.ID] = stored
	r.byEmail[normalizedEmail] = stored.ID
	return nil
}

func (r *InMemoryUserRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.User, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	u, ok := r.users[id]
	if !ok {
		return nil, ErrNotFound
	}
	copyUser := u
	return &copyUser, nil
}

func (r *InMemoryUserRepository) GetByEmail(ctx context.Context, email string) (*models.User, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	normalizedEmail := normalizeRepoEmail(email)

	r.mu.RLock()
	defer r.mu.RUnlock()

	id, ok := r.byEmail[normalizedEmail]
	if !ok {
		return nil, ErrNotFound
	}
	u, ok := r.users[id]
	if !ok {
		return nil, ErrNotFound
	}
	copyUser := u
	return &copyUser, nil
}

func normalizeRepoEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}
