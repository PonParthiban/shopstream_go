package repository

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type txContextKey struct{}

// DBQuerier is satisfied by both *pgxpool.Pool and pgx.Tx.
type DBQuerier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// withTx attaches an active pgx.Tx to ctx so repository calls participate in the same transaction.
func withTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txContextKey{}, tx)
}

func txFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txContextKey{}).(pgx.Tx)
	return tx, ok && tx != nil
}

// QuerierFromContext returns the active transaction from ctx if present, otherwise pool.
func QuerierFromContext(ctx context.Context, pool *pgxpool.Pool) DBQuerier {
	if tx, ok := txFromContext(ctx); ok {
		return tx
	}
	return pool
}

func querierFromContext(ctx context.Context, pool *pgxpool.Pool) DBQuerier {
	return QuerierFromContext(ctx, pool)
}

// Transactor runs a function inside an atomic persistence unit of work.
type Transactor interface {
	WithinTransaction(ctx context.Context, fn func(ctx context.Context) error) error
}

// PostgresTransactor implements Transactor using pgxpool transactions.
type PostgresTransactor struct {
	pool *pgxpool.Pool
}

// NewPostgresTransactor creates a Transactor backed by a pgxpool.Pool.
func NewPostgresTransactor(pool *pgxpool.Pool) *PostgresTransactor {
	return &PostgresTransactor{pool: pool}
}

func (t *PostgresTransactor) WithinTransaction(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, alreadyInTx := txFromContext(ctx); alreadyInTx {
		return fn(ctx)
	}

	tx, err := t.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return mapPGError(err)
	}

	txCtx := withTx(ctx, tx)
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()

	if err := fn(txCtx); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return mapPGError(err)
	}
	committed = true
	return nil
}
