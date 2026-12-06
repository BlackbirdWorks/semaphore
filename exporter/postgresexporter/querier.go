package postgresexporter

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Querier is what the exporter needs of a database: a transaction, and the end of its use. A test stands in for it
// with a stub that records the statements.
type Querier interface {
	// Begin starts a transaction.
	Begin(ctx context.Context) (Tx, error)
	// Close releases the connections.
	Close()
}

// Tx is a transaction.
type Tx interface {
	// Exec runs the statement with its arguments. The results of the statement are not needed.
	Exec(ctx context.Context, sql string, args ...any) error
	// Commit ends the transaction and keeps its changes.
	Commit(ctx context.Context) error
	// Rollback ends the transaction and drops its changes.
	Rollback(ctx context.Context) error
}

// NewQuerier is the [Querier] of a pool of the driver. Closing it closes the pool.
func NewQuerier(pool *pgxpool.Pool) Querier { return poolQuerier{pool: pool} }

type poolQuerier struct{ pool *pgxpool.Pool }

func (p poolQuerier) Begin(ctx context.Context) (Tx, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	return pgxTx{tx: tx}, nil
}

func (p poolQuerier) Close() { p.pool.Close() }

type pgxTx struct{ tx pgx.Tx }

func (t pgxTx) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := t.tx.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

func (t pgxTx) Commit(ctx context.Context) error {
	err := t.tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

func (t pgxTx) Rollback(ctx context.Context) error {
	err := t.tx.Rollback(ctx)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}
