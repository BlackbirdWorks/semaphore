// Package startstore gives the requests of a store the deadline of the start of the relay. While the start is open, a
// request of the first pull carries the one shared deadline ([startbound.Window]); when the time is over the request is
// cancelled and fails as a timeout, so the source reports an error and goes on by its normal polling. After the start,
// or when the pull completed, a request keeps only its own timeouts.
package startstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/startbound"
)

// guard is what the store and the lister of one connection share.
type guard struct {
	win        *startbound.Window
	connection string
	once       sync.Once
}

// Store is an object store whose requests carry the deadline of the start.
type Store struct {
	inner objectstore.ObjectStore
	g     *guard
}

// Lister is a lister whose requests carry the deadline of the start.
type Lister struct {
	inner objectstore.Lister
	g     *guard
}

// Wrap puts the store, and the lister when there is one, under the start window of the relay. The lister it returns is
// nil when lister is nil. connection is the name of the connection, for the line in the log.
func Wrap(
	connection string, win *startbound.Window, store objectstore.ObjectStore, lister objectstore.Lister,
) (*Store, *Lister) {
	g := &guard{win: win, connection: connection}

	var wrapped *Lister
	if lister != nil {
		wrapped = &Lister{inner: lister, g: g}
	}

	return &Store{inner: store, g: g}, wrapped
}

// call runs one request under the window. A request that the end of the start cut fails as a timeout.
func call[T any](ctx context.Context, g *guard, run func(context.Context) (T, error)) (T, error) {
	bounded, release := g.win.Bound(ctx)
	defer release()

	out, err := run(bounded)
	if err == nil || ctx.Err() != nil || !errors.Is(bounded.Err(), context.DeadlineExceeded) {
		return out, err
	}

	g.once.Do(func() {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
			"the start timeout ended a request of a flag source: it is an error now, and the polling looks again",
			slog.String("connection", g.connection))
	})

	if _, isFetch := errors.AsType[*objectstore.FetchError](err); isFetch {
		return out, err
	}

	return out, &objectstore.FetchError{
		Err: fmt.Errorf("the start timeout passed: %w", err), Reason: objectstore.ReasonTimeout, Retryable: true,
	}
}

// Get implements [objectstore.ObjectStore].
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	return call(ctx, s.g, func(c context.Context) (objectstore.Object, error) { return s.inner.Get(c, req) })
}

// Close implements [objectstore.ObjectStore].
func (s *Store) Close(ctx context.Context) error {
	err := s.inner.Close(ctx)
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

// CloseIdleConnections implements [objectstore.ObjectStore].
func (s *Store) CloseIdleConnections() { s.inner.CloseIdleConnections() }

// List implements [objectstore.Lister].
func (l *Lister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	return call(ctx, l.g, func(c context.Context) (objectstore.ListPage, error) { return l.inner.List(c, req) })
}

// CanHead implements [objectstore.Lister].
func (l *Lister) CanHead() bool { return l.inner.CanHead() }

// Head implements [objectstore.Lister].
func (l *Lister) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	return call(ctx, l.g, func(c context.Context) (objectstore.ListEntry, error) { return l.inner.Head(c, key) })
}
