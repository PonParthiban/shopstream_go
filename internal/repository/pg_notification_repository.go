package repository

import (
	"context"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresNotificationRepository implements NotificationRepository backed by PostgreSQL via pgxpool.
type PostgresNotificationRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresNotificationRepository creates a PostgreSQL-backed NotificationRepository.
func NewPostgresNotificationRepository(pool *pgxpool.Pool) *PostgresNotificationRepository {
	return &PostgresNotificationRepository{pool: pool}
}

func (r *PostgresNotificationRepository) Create(ctx context.Context, notification *models.Notification) error {
	const query = `
		INSERT INTO notifications (id, order_id, user_id, channel, status, message, sent_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`

	q := querierFromContext(ctx, r.pool)
	_, err := q.Exec(
		ctx,
		query,
		notification.ID,
		notification.OrderID,
		notification.UserID,
		notification.Channel,
		notification.Status,
		notification.Message,
		notification.SentAt,
	)
	return mapPGError(err)
}

func (r *PostgresNotificationRepository) ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Notification, error) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		return []models.Notification{}, nil
	}

	const query = `
		SELECT id, order_id, user_id, channel, status, message, sent_at
		FROM notifications
		WHERE user_id = $1
		ORDER BY sent_at DESC, id DESC
		LIMIT $2 OFFSET $3`

	q := querierFromContext(ctx, r.pool)
	rows, err := q.Query(ctx, query, userID, limit, offset)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	notifications := make([]models.Notification, 0)
	for rows.Next() {
		var n models.Notification
		if err := rows.Scan(
			&n.ID,
			&n.OrderID,
			&n.UserID,
			&n.Channel,
			&n.Status,
			&n.Message,
			&n.SentAt,
		); err != nil {
			return nil, mapPGError(err)
		}
		notifications = append(notifications, n)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError(err)
	}
	return notifications, nil
}
