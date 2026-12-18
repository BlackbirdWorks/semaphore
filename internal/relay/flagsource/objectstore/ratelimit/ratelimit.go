// Package ratelimit caps the requests the relay makes through one connection. The cap is one counter per connection,
// shared by everything that uses it (the listings and reads of the polling source): a
// request over the cap is not made, it fails with [ErrRateLimited] and the caller retries at its next poll.
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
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

	current := l.now()
	// a clock that steps backward adds nothing and takes nothing; the bucket refills from the new time
	if elapsed := current.Sub(l.last); elapsed > 0 {
		l.tokens = min(l.rate, l.tokens+elapsed.Seconds()*l.rate)
	}

	l.last = current

	if l.tokens < 1 {
		l.refused.Add(1)

		return fmt.Errorf("%w: connection %q allows %d requests per second", ErrRateLimited, l.connection, l.perSecond)
	}

	l.tokens--

	return nil
}

// Store is an object store whose requests, and the ones of its lister, go through one limit.
type Store struct {
	inner objectstore.ObjectStore
	lim   *limiter
}

// Lister is a lister that shares the limit of a [Store].
type Lister struct {
	inner objectstore.Lister
	lim   *limiter
}

// Wrap puts the store, and the lister when there is one, behind a limit of perSecond requests per second on the
// connection. The lister it returns is nil when lister is nil.
func Wrap(connection string, perSecond int, store objectstore.ObjectStore, lister objectstore.Lister,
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

// Get implements [objectstore.ObjectStore].
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	err := s.lim.take()
	if err != nil {
		return objectstore.Object{}, err
	}

	obj, err := s.inner.Get(ctx, req)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("get: %w", err)
	}

	return obj, nil
}

// List implements [objectstore.Lister].
func (l *Lister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	err := l.lim.take()
	if err != nil {
		return objectstore.ListPage{}, err
	}

	page, err := l.inner.List(ctx, req)
	if err != nil {
		return objectstore.ListPage{}, fmt.Errorf("list: %w", err)
	}

	return page, nil
}

// CanHead implements [objectstore.Lister]: whether the lister behind the limit can describe one key. It makes no
// request.
func (l *Lister) CanHead() bool { return l.inner.CanHead() }

// Head implements [objectstore.Lister]. A store that cannot answer is asked nothing and costs no request of the
// limit.
func (l *Lister) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	if !l.inner.CanHead() {
		return objectstore.ListEntry{}, objectstore.ErrHeadUnsupported
	}

	err := l.lim.take()
	if err != nil {
		return objectstore.ListEntry{}, err
	}

	item, err := l.inner.Head(ctx, key)
	if err != nil {
		return objectstore.ListEntry{}, fmt.Errorf("head: %w", err)
	}

	return item, nil
}

// CloseIdleConnections passes the call on to the store behind the limit.
func (s *Store) CloseIdleConnections() { s.inner.CloseIdleConnections() }

// Close closes the store behind the limit.
func (s *Store) Close(ctx context.Context) error {
	err := s.inner.Close(ctx)
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

var _ objectstore.ObjectStore = (*Store)(nil)
