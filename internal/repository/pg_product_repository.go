package repository

import (
	"context"
	"fmt"
	"sort"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresProductRepository implements ProductRepository backed by PostgreSQL via pgxpool.
type PostgresProductRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresProductRepository creates a PostgreSQL-backed ProductRepository.
func NewPostgresProductRepository(pool *pgxpool.Pool) *PostgresProductRepository {
	return &PostgresProductRepository{pool: pool}
}

func (r *PostgresProductRepository) Create(ctx context.Context, product *models.Product) error {
	const query = `
		INSERT INTO products (id, name, description, price_cents, stock, category, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`

	q := querierFromContext(ctx, r.pool)
	_, err := q.Exec(
		ctx,
		query,
		product.ID,
		product.Name,
		product.Description,
		product.PriceCents,
		product.Stock,
		product.Category,
		product.CreatedAt,
		product.UpdatedAt,
	)
	return mapPGError(err)
}

func (r *PostgresProductRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Product, error) {
	const query = `
		SELECT id, name, description, price_cents, stock, category, created_at, updated_at
		FROM products
		WHERE id = $1`

	q := querierFromContext(ctx, r.pool)
	var p models.Product
	err := q.QueryRow(ctx, query, id).Scan(
		&p.ID,
		&p.Name,
		&p.Description,
		&p.PriceCents,
		&p.Stock,
		&p.Category,
		&p.CreatedAt,
		&p.UpdatedAt,
	)
	if err != nil {
		return nil, mapPGError(err)
	}
	return &p, nil
}

func (r *PostgresProductRepository) List(ctx context.Context, limit, offset int) ([]models.Product, error) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		return []models.Product{}, nil
	}

	const query = `
		SELECT id, name, description, price_cents, stock, category, created_at, updated_at
		FROM products
		ORDER BY created_at ASC, id ASC
		LIMIT $1 OFFSET $2`

	q := querierFromContext(ctx, r.pool)
	rows, err := q.Query(ctx, query, limit, offset)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	products := make([]models.Product, 0)
	for rows.Next() {
		var p models.Product
		if err := rows.Scan(
			&p.ID,
			&p.Name,
			&p.Description,
			&p.PriceCents,
			&p.Stock,
			&p.Category,
			&p.CreatedAt,
			&p.UpdatedAt,
		); err != nil {
			return nil, mapPGError(err)
		}
		products = append(products, p)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError(err)
	}
	return products, nil
}

func (r *PostgresProductRepository) Update(ctx context.Context, product *models.Product) error {
	const query = `
		UPDATE products
		SET name = $2, description = $3, price_cents = $4, stock = $5, category = $6
		WHERE id = $1
		RETURNING created_at, updated_at`

	q := querierFromContext(ctx, r.pool)
	err := q.QueryRow(
		ctx,
		query,
		product.ID,
		product.Name,
		product.Description,
		product.PriceCents,
		product.Stock,
		product.Category,
	).Scan(&product.CreatedAt, &product.UpdatedAt)
	return mapPGError(err)
}

func (r *PostgresProductRepository) Delete(ctx context.Context, id uuid.UUID) error {
	const query = `DELETE FROM products WHERE id = $1`

	q := querierFromContext(ctx, r.pool)
	tag, err := q.Exec(ctx, query, id)
	if err != nil {
		return mapPGError(err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *PostgresProductRepository) SetStock(ctx context.Context, id uuid.UUID, quantity int) (*models.Product, error) {
	const query = `
		UPDATE products
		SET stock = $2
		WHERE id = $1
		RETURNING id, name, description, price_cents, stock, category, created_at, updated_at`

	q := querierFromContext(ctx, r.pool)
	var p models.Product
	err := q.QueryRow(ctx, query, id, quantity).Scan(
		&p.ID,
		&p.Name,
		&p.Description,
		&p.PriceCents,
		&p.Stock,
		&p.Category,
		&p.CreatedAt,
		&p.UpdatedAt,
	)
	if err != nil {
		return nil, mapPGError(err)
	}
	return &p, nil
}

// DeductStockBatch locks requested product rows in deterministic product_id order (FOR UPDATE),
// verifies existence and available stock, deducts quantities, and returns pre-deduction snapshots.
func (r *PostgresProductRepository) DeductStockBatch(ctx context.Context, items []models.OrderItemRequest) (map[uuid.UUID]models.Product, error) {
	if len(items) == 0 {
		return map[uuid.UUID]models.Product{}, nil
	}

	tx, ownTx := txFromContext(ctx)
	var err error
	if !ownTx {
		tx, err = r.pool.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return nil, mapPGError(err)
		}
		defer func() {
			if err != nil {
				_ = tx.Rollback(ctx)
			}
		}()
	}

	// Sort by product_id to acquire row locks in a consistent order and prevent deadlocks.
	sorted := make([]models.OrderItemRequest, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ProductID.String() < sorted[j].ProductID.String()
	})

	const lockQuery = `
		SELECT id, name, description, price_cents, stock, category, created_at, updated_at
		FROM products
		WHERE id = $1
		FOR UPDATE`

	const deductQuery = `
		UPDATE products
		SET stock = stock - $2
		WHERE id = $1`

	snapshots := make(map[uuid.UUID]models.Product, len(sorted))
	for _, item := range sorted {
		var p models.Product
		err = tx.QueryRow(ctx, lockQuery, item.ProductID).Scan(
			&p.ID,
			&p.Name,
			&p.Description,
			&p.PriceCents,
			&p.Stock,
			&p.Category,
			&p.CreatedAt,
			&p.UpdatedAt,
		)
		if err != nil {
			mapped := mapPGError(err)
			if mapped == ErrNotFound {
				err = fmt.Errorf("%w: product %s", ErrNotFound, item.ProductID)
				return nil, err
			}
			err = mapped
			return nil, err
		}

		if p.Stock < item.Quantity {
			err = fmt.Errorf("%w: product %s has %d in stock, requested %d", ErrInsufficientStock, item.ProductID, p.Stock, item.Quantity)
			return nil, err
		}
		snapshots[item.ProductID] = p
	}

	for _, item := range sorted {
		if _, err = tx.Exec(ctx, deductQuery, item.ProductID, item.Quantity); err != nil {
			err = mapPGError(err)
			return nil, err
		}
	}

	if !ownTx {
		if err = tx.Commit(ctx); err != nil {
			return nil, mapPGError(err)
		}
	}

	return snapshots, nil
}

func (r *PostgresProductRepository) RestoreStockBatch(ctx context.Context, items []models.OrderItemRequest) error {
	if len(items) == 0 {
		return nil
	}

	// Sort by product_id to match DeductStockBatch lock ordering and prevent deadlocks.
	sorted := make([]models.OrderItemRequest, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ProductID.String() < sorted[j].ProductID.String()
	})

	const restoreQuery = `
		UPDATE products
		SET stock = stock + $2
		WHERE id = $1`

	q := querierFromContext(ctx, r.pool)
	for _, item := range sorted {
		tag, err := q.Exec(ctx, restoreQuery, item.ProductID, item.Quantity)
		if err != nil {
			return mapPGError(err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: product %s", ErrNotFound, item.ProductID)
		}
	}
	return nil
}
