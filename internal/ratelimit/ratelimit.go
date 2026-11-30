// Package ratelimit caps the requests the relay makes through one connection. The cap is one counter per connection,
// shared by everything that uses it (the listings and reads of the direct way, and the reader of the published way): a
// request over the cap is not made, it fails with [ErrRateLimited] and the caller retries at its next poll.
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// ErrRateLimited is the cause of a request that was not made because the limit of its connection was reached.
var ErrRateLimited = errors.New("request rate limit reached")

// limiter is a token bucket on the injected clock with a burst of one second's worth of requests.
type limiter struct {
	now        func() time.Time
	last       time.Time
	connection string
	rate       float64
	tokens     float64
	perSecond  int
	mu         sync.Mutex
	// refused counts the requests that were not made because the limit was reached.
	refused atomic.Uint64
}

// take uses one request of the limit, or fails with [ErrRateLimited] when none is left.
func (l *limiter) take() error {
	if l.perSecond <= 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	at := l.now()
	l.tokens = min(l.rate, l.tokens+at.Sub(l.last).Seconds()*l.rate)
	l.last = at

	if l.tokens < 1 {
		l.refused.Add(1)

		return fmt.Errorf("%w: connection %q allows %d requests per second", ErrRateLimited, l.connection, l.perSecond)
	}

	l.tokens--

	return nil
}

// Store is an object store whose requests, and the ones of its lister, go through one limit.
type Store struct {
	inner manifestreader.ObjectStore
	lim   *limiter
}

// Lister is a lister that shares the limit of a [Store].
type Lister struct {
	inner manifestreader.Lister
	lim   *limiter
}

// Wrap puts the store, and the lister when there is one, behind a limit of perSecond requests per second on the
// connection. The lister it returns is nil when lister is nil.
func Wrap(connection string, perSecond int, store manifestreader.ObjectStore, lister manifestreader.Lister,
	now func() time.Time,
) (*Store, *Lister) {
	lim := &limiter{
		connection: connection, perSecond: perSecond, rate: float64(perSecond), tokens: float64(perSecond), now: now,
		last: now(),
	}

	var limitedLister *Lister
	if lister != nil {
		limitedLister = &Lister{inner: lister, lim: lim}
	}

	return &Store{inner: store, lim: lim}, limitedLister
}

// Connection is the name of the connection the limit belongs to.
func (s *Store) Connection() string { return s.lim.connection }

// PerSecond is the limit, in requests per second.
func (s *Store) PerSecond() int { return s.lim.perSecond }

// Refused is the number of requests of the connection that were refused because the limit was reached, since the
// store was made.
func (s *Store) Refused() uint64 { return s.lim.refused.Load() }

// Get implements [manifestreader.ObjectStore].
func (s *Store) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	err := s.lim.take()
	if err != nil {
		return manifestreader.Object{}, err
	}

	obj, err := s.inner.Get(ctx, req)
	if err != nil {
		return manifestreader.Object{}, fmt.Errorf("get: %w", err)
	}

	return obj, nil
}

// List implements [manifestreader.Lister].
func (l *Lister) List(ctx context.Context, req manifestreader.ListRequest) ([]manifestreader.ListEntry, error) {
	err := l.lim.take()
	if err != nil {
		return nil, err
	}

	entries, err := l.inner.List(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("list: %w", err)
	}

	return entries, nil
}

// CloseIdleConnections passes the call on to the store behind the limit, when it has such a method.
func (s *Store) CloseIdleConnections() {
	if idler, ok := s.inner.(interface{ CloseIdleConnections() }); ok {
		idler.CloseIdleConnections()
	}
}

// Close closes the store behind the limit, when it can be closed.
func (s *Store) Close() error {
	closer, ok := s.inner.(io.Closer)
	if !ok {
		return nil
	}

	err := closer.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}
