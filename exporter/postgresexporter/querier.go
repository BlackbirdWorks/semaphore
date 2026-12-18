package postgresexporter

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Querier is what the exporter needs of a database: a transaction, and the end of its use. [PoolQuerier] is the one of
// the relay; a test stands in for it with a stub that records the statements.
type Querier interface {
	// Begin starts a transaction.
	Begin(ctx context.Context) (Tx, error)
	// Close releases the connections.
	Close()
}

// Tx is a transaction, as the functions that run it. The functions are never nil.
type Tx struct {
	// Exec runs the statement with its arguments. The results of the statement are not needed.
	Exec func(ctx context.Context, sql string, args ...any) error
	// Commit ends the transaction and keeps its changes.
	Commit func(ctx context.Context) error
	// Rollback ends the transaction and drops its changes.
	Rollback func(ctx context.Context) error
}

// PoolQuerier is the [Querier] of a pool of the driver. Closing it closes the pool.
type PoolQuerier struct{ pool *pgxpool.Pool }

// NewQuerier is the [Querier] of the pool.
func NewQuerier(pool *pgxpool.Pool) PoolQuerier { return PoolQuerier{pool: pool} }

// Begin starts a transaction on a connection of the pool.
func (p PoolQuerier) Begin(ctx context.Context) (Tx, error) {
	txn, err := p.pool.Begin(ctx)
	if err != nil {
		return Tx{}, fmt.Errorf("acquire connection: %w", err)
	}

	return Tx{
		Exec: func(ctx context.Context, sql string, args ...any) error {
			_, execErr := txn.Exec(ctx, sql, args...)

			return wrapped(execErr)
		},
		Commit:   func(ctx context.Context) error { return wrapped(txn.Commit(ctx)) },
		Rollback: func(ctx context.Context) error { return wrapped(txn.Rollback(ctx)) },
	}, nil
}

// Close closes the pool.
func (p PoolQuerier) Close() { p.pool.Close() }

// wrapped keeps the error of the driver for [errors.Is] and [errors.As] and adds nothing to it.
func wrapped(err error) error {
	if err == nil {
		return nil
	}

	return err
}
