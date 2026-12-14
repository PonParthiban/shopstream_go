package repository

import (
	"context"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresUserRepository implements UserRepository backed by PostgreSQL via pgxpool.
type PostgresUserRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresUserRepository creates a PostgreSQL-backed UserRepository.
func NewPostgresUserRepository(pool *pgxpool.Pool) *PostgresUserRepository {
	return &PostgresUserRepository{pool: pool}
}

func (r *PostgresUserRepository) Create(ctx context.Context, user *models.User) error {
	normalizedEmail := normalizeRepoEmail(user.Email)

	const query = `
		INSERT INTO users (id, name, email, password_hash, created_at)
		VALUES ($1, $2, $3, $4, $5)`

	q := querierFromContext(ctx, r.pool)
	_, err := q.Exec(ctx, query, user.ID, user.Name, normalizedEmail, user.PasswordHash, user.CreatedAt)
	if err != nil {
		return mapPGError(err)
	}

	user.Email = normalizedEmail
	return nil
}

func (r *PostgresUserRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.User, error) {
	const query = `
		SELECT id, name, email, password_hash, created_at
		FROM users
		WHERE id = $1`

	q := querierFromContext(ctx, r.pool)
	var u models.User
	err := q.QueryRow(ctx, query, id).Scan(&u.ID, &u.Name, &u.Email, &u.PasswordHash, &u.CreatedAt)
	if err != nil {
		return nil, mapPGError(err)
	}
	return &u, nil
}

func (r *PostgresUserRepository) GetByEmail(ctx context.Context, email string) (*models.User, error) {
	normalizedEmail := normalizeRepoEmail(email)

	const query = `
		SELECT id, name, email, password_hash, created_at
		FROM users
		WHERE email = $1`

	q := querierFromContext(ctx, r.pool)
	var u models.User
	err := q.QueryRow(ctx, query, normalizedEmail).Scan(&u.ID, &u.Name, &u.Email, &u.PasswordHash, &u.CreatedAt)
	if err != nil {
		return nil, mapPGError(err)
	}
	return &u, nil
}
