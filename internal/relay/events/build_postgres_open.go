package events

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/internal/usagekit/sqlstate"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
)

// PostgresReaderPool is what the usage reader of a postgresql exporter needs of a pool: a ping, the query function
// and the close.
type PostgresReaderPool interface {
	Ping(ctx context.Context) error
	Querier() postgresstore.QueryFunc
	Close()
}

// pgxPool is the [PostgresReaderPool] of a pool of the driver.
type pgxPool struct{ *pgxpool.Pool }

// Querier is the query method of the pool.
func (p pgxPool) Querier() postgresstore.QueryFunc { return p.Query }

// openPostgresStore opens the reader store of a postgresql exporter: it makes a pool on the connection of the entry and
// reads the tables of its prefix. A pool does not connect when it is made, so the open pings the server within its
// context: a database that is down fails the open (and the pool is closed), not the first query. The pool is closed
// with the reader. Each read is bound by readTimeout (the request timeout of the connection), so a read that waits on
// a table lock frees its pool connection. The reads that follow run on the context of the request, so the statements
// are client spans under the request; the open is bounded and traced by the usage source.
func openPostgresStore(
	newPool func() (PostgresReaderPool, error), prefix string, now func() time.Time, readTimeout time.Duration,
) openUsageStore {
	return func(ctx context.Context) (usage.Store, io.Closer, error) {
		dial := DialWithin(ctx, newPool)
		if dial.Err != nil {
			return nil, nil, fmt.Errorf("dial: %w", dial.Err)
		}

		pool := dial.Client

		// every exit but the success closes the pool, a panic of the driver or of the adapter included. A ping that
		// ends with its context leaves the connection that the pool was still making: the pool finishes it in the
		// background and keeps it, so only Close ends it (a test holds a server that never answers and sees the
		// socket closed). A failure of the adapter after a good ping cannot happen (it checks the prefix the way the
		// exporter does), so that exit is not covered by a test.
		opened := false

		defer func() {
			if !opened {
				pool.Close()
			}
		}()

		err := pool.Ping(ctx)
		if err != nil {
			// the error of a ping can quote the address: only its class is kept
			return nil, nil, fmt.Errorf("ping: %w", sqlstate.Reduce(err))
		}

		usageStore, err := postgresstore.New(
			pool.Querier(),
			postgresstore.WithTablePrefix(prefix),
			postgresstore.WithNow(now),
			postgresstore.WithReadTimeout(readTimeout),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("usage store: %w", err)
		}

		opened = true

		return usageStore, closeFunc(func() error {
			pool.Close()

			return nil
		}), nil
	}
}
