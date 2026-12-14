package repository

import (
	"context"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresOrderRepository implements OrderRepository backed by PostgreSQL via pgxpool.
type PostgresOrderRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresOrderRepository creates a PostgreSQL-backed OrderRepository.
func NewPostgresOrderRepository(pool *pgxpool.Pool) *PostgresOrderRepository {
	return &PostgresOrderRepository{pool: pool}
}

func (r *PostgresOrderRepository) Create(ctx context.Context, order *models.Order) error {
	tx, ownTx := txFromContext(ctx)
	var err error
	if !ownTx {
		tx, err = r.pool.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return mapPGError(err)
		}
		defer func() {
			if err != nil {
				_ = tx.Rollback(context.Background())
			}
		}()
	}

	const insertOrderQuery = `
		INSERT INTO orders (id, user_id, total_amount_cents, status, created_at)
		VALUES ($1, $2, $3, $4, $5)`

	if _, err = tx.Exec(
		ctx,
		insertOrderQuery,
		order.ID,
		order.UserID,
		order.TotalAmountCents,
		string(order.Status),
		order.CreatedAt,
	); err != nil {
		err = mapPGError(err)
		return err
	}

	const insertItemQuery = `
		INSERT INTO order_items (order_id, product_id, line_position, quantity, unit_price_cents)
		VALUES ($1, $2, $3, $4, $5)`

	for idx, item := range order.Items {
		if _, err = tx.Exec(
			ctx,
			insertItemQuery,
			order.ID,
			item.ProductID,
			idx,
			item.Quantity,
			item.UnitPriceCents,
		); err != nil {
			err = mapPGError(err)
			return err
		}
	}

	if !ownTx {
		if err = tx.Commit(ctx); err != nil {
			return mapPGError(err)
		}
	}
	return nil
}

func (r *PostgresOrderRepository) GetByIDAndUser(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	return r.getByIDAndUser(ctx, id, userID, false)
}

func (r *PostgresOrderRepository) GetByIDAndUserForUpdate(ctx context.Context, id, userID uuid.UUID) (*models.Order, error) {
	return r.getByIDAndUser(ctx, id, userID, true)
}

func (r *PostgresOrderRepository) getByIDAndUser(ctx context.Context, id, userID uuid.UUID, forUpdate bool) (*models.Order, error) {
	orderQuery := `
		SELECT id, user_id, total_amount_cents, status, created_at
		FROM orders
		WHERE id = $1 AND user_id = $2`
	if forUpdate {
		orderQuery += " FOR UPDATE"
	}

	q := querierFromContext(ctx, r.pool)
	var order models.Order
	var status string
	err := q.QueryRow(ctx, orderQuery, id, userID).Scan(
		&order.ID,
		&order.UserID,
		&order.TotalAmountCents,
		&status,
		&order.CreatedAt,
	)
	if err != nil {
		return nil, mapPGError(err)
	}
	order.Status = models.OrderStatus(status)

	const itemsQuery = `
		SELECT product_id, quantity, unit_price_cents
		FROM order_items
		WHERE order_id = $1
		ORDER BY line_position ASC`

	rows, err := q.Query(ctx, itemsQuery, order.ID)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	order.Items = make([]models.OrderItem, 0)
	for rows.Next() {
		var item models.OrderItem
		if err := rows.Scan(&item.ProductID, &item.Quantity, &item.UnitPriceCents); err != nil {
			return nil, mapPGError(err)
		}
		order.Items = append(order.Items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError(err)
	}

	return &order, nil
}

func (r *PostgresOrderRepository) UpdateStatus(ctx context.Context, id, userID uuid.UUID, expectedFrom, newStatus models.OrderStatus) error {
	const query = `
		UPDATE orders
		SET status = $4
		WHERE id = $1 AND user_id = $2 AND status = $3`

	q := querierFromContext(ctx, r.pool)
	tag, err := q.Exec(ctx, query, id, userID, string(expectedFrom), string(newStatus))
	if err != nil {
		return mapPGError(err)
	}
	if tag.RowsAffected() == 0 {
		// Distinguish non-existent/other-user order (404) from concurrent status change (409).
		var exists bool
		const existsQuery = `SELECT EXISTS(SELECT 1 FROM orders WHERE id = $1 AND user_id = $2)`
		if err := q.QueryRow(ctx, existsQuery, id, userID).Scan(&exists); err != nil {
			return mapPGError(err)
		}
		if !exists {
			return ErrNotFound
		}
		return ErrConflict
	}
	return nil
}

func (r *PostgresOrderRepository) ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]models.Order, error) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		return []models.Order{}, nil
	}

	const ordersQuery = `
		SELECT id, user_id, total_amount_cents, status, created_at
		FROM orders
		WHERE user_id = $1
		ORDER BY created_at ASC, id ASC
		LIMIT $2 OFFSET $3`

	q := querierFromContext(ctx, r.pool)
	rows, err := q.Query(ctx, ordersQuery, userID, limit, offset)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	orders := make([]models.Order, 0)
	orderIDs := make([]uuid.UUID, 0)
	indexByID := make(map[uuid.UUID]int)

	for rows.Next() {
		var o models.Order
		var status string
		if err := rows.Scan(&o.ID, &o.UserID, &o.TotalAmountCents, &status, &o.CreatedAt); err != nil {
			return nil, mapPGError(err)
		}
		o.Status = models.OrderStatus(status)
		o.Items = make([]models.OrderItem, 0)
		indexByID[o.ID] = len(orders)
		orderIDs = append(orderIDs, o.ID)
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError(err)
	}

	if len(orders) == 0 {
		return orders, nil
	}

	const batchItemsQuery = `
		SELECT order_id, product_id, quantity, unit_price_cents
		FROM order_items
		WHERE order_id = ANY($1)
		ORDER BY order_id ASC, line_position ASC`

	itemRows, err := q.Query(ctx, batchItemsQuery, orderIDs)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer itemRows.Close()

	for itemRows.Next() {
		var orderID uuid.UUID
		var item models.OrderItem
		if err := itemRows.Scan(&orderID, &item.ProductID, &item.Quantity, &item.UnitPriceCents); err != nil {
			return nil, mapPGError(err)
		}
		if idx, ok := indexByID[orderID]; ok {
			orders[idx].Items = append(orders[idx].Items, item)
		}
	}
	if err := itemRows.Err(); err != nil {
		return nil, mapPGError(err)
	}

	return orders, nil
}
