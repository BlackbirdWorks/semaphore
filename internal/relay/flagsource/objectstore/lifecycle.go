package objectstore

import (
	"context"
)

// NoLifecycle is the lifecycle of a store that holds nothing to release: embed it to give [ObjectStore] its
// Close and CloseIdleConnections, and define the one that the store has (a method of the store wins over the
// embedded one).
//
// A wrapper of a store never embeds it: it forwards both methods to the store it wraps, so that a capability that
// is added to the port breaks the build of a wrapper that forgets it.
type NoLifecycle struct{}

// Close does nothing: there is no client to release.
func (NoLifecycle) Close(context.Context) error { return nil }

// CloseIdleConnections does nothing: there is no pool of idle connections.
func (NoLifecycle) CloseIdleConnections() {}

// ReleaseStores releases the stores of an owner that stops using them: first the idle connections of every store, in
// the order given, then the client of every store (Close), in the same order. Each method runs once per store. A store
// that fails to close does not stop the others: onError receives each error, in order (nil drops them). ctx bounds the
// closes: a store that did not finish by then reports the end of ctx.
func ReleaseStores(ctx context.Context, stores []ObjectStore, onError func(error)) {
	for _, store := range stores {
		store.CloseIdleConnections()
	}

	for _, store := range stores {
		err := store.Close(ctx)
		if err != nil && onError != nil {
			onError(err)
		}
	}
}
