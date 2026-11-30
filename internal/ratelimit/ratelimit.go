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
}

// take uses one request of the limit, or fails with [ErrRateLimited] when none is left.
func (l *limiter) take() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	at := l.now()
	l.tokens = min(l.rate, l.tokens+at.Sub(l.last).Seconds()*l.rate)
	l.last = at

	if l.tokens < 1 {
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
// connection. A limit of zero or less returns them as they are.
func Wrap(
	connection string, perSecond int, store manifestreader.ObjectStore, lister manifestreader.Lister,
	now func() time.Time,
) (manifestreader.ObjectStore, manifestreader.Lister) {
	if perSecond <= 0 {
		return store, lister
	}

	lim := &limiter{
		connection: connection, perSecond: perSecond, rate: float64(perSecond), tokens: float64(perSecond), now: now,
		last: now(),
	}

	var limitedLister manifestreader.Lister
	if lister != nil {
		limitedLister = &Lister{inner: lister, lim: lim}
	}

	return &Store{inner: store, lim: lim}, limitedLister
}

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
