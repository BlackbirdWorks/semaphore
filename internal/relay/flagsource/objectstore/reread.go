package objectstore

import (
	"context"
	"sync/atomic"
)

// rereadKey is the key of the counter of repeated reads in a context.
type rereadKey struct{}

// WithRereadCounter returns a context in which a store adds one to counter each time it repeats a read of an object
// because the value changed while it was read. The reader that owns counter publishes it; the store never sees a
// metrics client.
func WithRereadCounter(ctx context.Context, counter *atomic.Uint64) context.Context {
	return context.WithValue(ctx, rereadKey{}, counter)
}

// CountReread is called by a store each time it reads an object again for the reason above. It does nothing when the
// context carries no counter.
func CountReread(ctx context.Context) {
	counter, ok := ctx.Value(rereadKey{}).(*atomic.Uint64)
	if ok && counter != nil {
		counter.Add(1)
	}
}
