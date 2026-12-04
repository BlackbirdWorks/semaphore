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
	shared := &guard{win: win, connection: connection}

	var wrapped *Lister
	if lister != nil {
		wrapped = &Lister{inner: lister, g: shared}
	}

	return &Store{inner: store, g: shared}, wrapped
}

// run runs one request under the window. A request that the end of the start cut fails as a timeout.
func (bound *guard) run(ctx context.Context, request func(context.Context) error) error {
	bounded, release := bound.win.Bound(ctx)
	defer release()

	err := request(bounded)
	if err == nil || ctx.Err() != nil || !errors.Is(bounded.Err(), context.DeadlineExceeded) {
		return err
	}

	bound.once.Do(func() {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
			"the start timeout ended a request of a flag source: it is an error now, and the polling looks again",
			slog.String("connection", bound.connection))
	})

	if _, isFetch := errors.AsType[*objectstore.FetchError](err); isFetch {
		return err
	}

	return &objectstore.FetchError{
		Err: fmt.Errorf("the start timeout passed: %w", err), Reason: objectstore.ReasonTimeout, Retryable: true,
	}
}

// Get implements [objectstore.ObjectStore].
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	var obj objectstore.Object

	err := s.g.run(ctx, func(c context.Context) error {
		var getErr error

		obj, getErr = s.inner.Get(c, req)
		if getErr != nil {
			return fmt.Errorf("get: %w", getErr)
		}

		return nil
	})

	return obj, err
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
	var page objectstore.ListPage

	err := l.g.run(ctx, func(c context.Context) error {
		var listErr error

		page, listErr = l.inner.List(c, req)
		if listErr != nil {
			return fmt.Errorf("list: %w", listErr)
		}

		return nil
	})

	return page, err
}

// CanHead implements [objectstore.Lister].
func (l *Lister) CanHead() bool { return l.inner.CanHead() }

// Head implements [objectstore.Lister].
func (l *Lister) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	var entry objectstore.ListEntry

	err := l.g.run(ctx, func(c context.Context) error {
		var headErr error

		entry, headErr = l.inner.Head(c, key)
		if headErr != nil {
			return fmt.Errorf("head: %w", headErr)
		}

		return nil
	})

	return entry, err
}
