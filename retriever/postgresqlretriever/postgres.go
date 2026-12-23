package postgresqlretriever

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

var errInvalidPostgreSQLURI = errors.New("invalid PostgreSQL URI")

type poolEntry struct {
	pool     *pgxpool.Pool
	refCount int
}

// PoolRegistry shares the connection pools between the retrievers that use the same database URI:
// a pool is created for the first retriever that asks for a URI, reused by the next ones, and closed
// when the last one releases it. The retrievers of the flag sets of a relay proxy get the registry of
// the relay (Retriever.Pools), so that flag sets on one database do not each open their own pool; a
// retriever without a registry gets one of its own, and shares nothing.
type PoolRegistry struct {
	pools map[string]*poolEntry
	// creating holds the pools that are being opened: the opening runs without mu, so a slow database blocks the
	// calls for its own URI only.
	creating map[string]*poolOpening
	mu       sync.Mutex
}

// poolOpening is the opening of one pool, awaited by the calls for the same URI.
type poolOpening struct {
	done chan struct{}
}

// NewPoolRegistry creates an empty registry.
func NewPoolRegistry() *PoolRegistry {
	return &PoolRegistry{pools: make(map[string]*poolEntry), creating: make(map[string]*poolOpening)}
}

// GetPool returns a pool for a given URI, creating it if needed. The lock is not held while the pool is opened: a call
// for another URI does not wait, and a call for the same URI waits for the opening or for its own context.
func (p *PoolRegistry) GetPool(ctx context.Context, uri string) (*pgxpool.Pool, error) {
	for {
		p.mu.Lock()

		// If already exists, bump refCount
		if entry, ok := p.pools[uri]; ok {
			entry.refCount++
			p.mu.Unlock()

			return entry.pool, nil
		}

		if opening, ok := p.creating[uri]; ok {
			p.mu.Unlock()

			select {
			case <-opening.done:
				// the pool is there now, or the opening failed and this call opens it
				continue
			case <-ctx.Done():
				return nil, fmt.Errorf("waiting for the PostgreSQL pool: %w", ctx.Err())
			}
		}

		opening := &poolOpening{done: make(chan struct{})}
		p.creating[uri] = opening
		p.mu.Unlock()

		return p.open(ctx, uri, opening)
	}
}

// openPool creates a pool and checks that the database answers.
func openPool(ctx context.Context, uri string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(uri)
	if err != nil {
		// Drop the driver parse error because it can quote fragments of the URI containing credentials.
		return nil, fmt.Errorf("creating the PostgreSQL pool: %w", errInvalidPostgreSQLURI)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("creating the PostgreSQL pool: %w", urlredact.RedactURLError(err))
	}

	pingErr := pool.Ping(ctx)
	if pingErr != nil {
		pool.Close()

		return nil, fmt.Errorf("ping postgres pool: %w", urlredact.RedactURLError(pingErr))
	}

	return pool, nil
}

// ReleasePool decreases refCount and closes/removes when it hits zero.
func (p *PoolRegistry) ReleasePool(_ context.Context, uri string) {
	p.mu.Lock()

	entry, ok := p.pools[uri]
	if !ok {
		p.mu.Unlock()

		return // nothing to do
	}

	entry.refCount--
	if entry.refCount > 0 {
		p.mu.Unlock()

		return
	}

	// the entry leaves the registry under the lock; the pool closes after it, because Close waits for the connections
	// in use and must not hold the calls for the other URIs. A call that asks for this URI meanwhile opens a new pool.
	delete(p.pools, uri)
	p.mu.Unlock()

	entry.pool.Close()
}

// open creates the pool for the call that owns the opening and wakes the calls that wait for it.
func (p *PoolRegistry) open(ctx context.Context, uri string, opening *poolOpening) (*pgxpool.Pool, error) {
	completed := false

	defer func() {
		if completed {
			return
		}

		p.mu.Lock()
		delete(p.creating, uri)
		p.mu.Unlock()
		close(opening.done)
	}()

	pool, err := openPool(ctx, uri)

	p.mu.Lock()
	delete(p.creating, uri)

	if err == nil {
		p.pools[uri] = &poolEntry{pool: pool, refCount: 1}
	}

	p.mu.Unlock()

	completed = true

	close(opening.done)

	return pool, err
}
