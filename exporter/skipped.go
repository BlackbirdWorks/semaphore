package exporter

import (
	"context"
	"sync/atomic"
)

type skipCounterKey struct{}

// SkipCounter counts the events that an exporter skipped during one call of Export: events it can never deliver (too
// large for the destination, not encodable) while it delivered the rest. A call that skips events returns no error,
// so the caller does not send the whole batch again; the count tells the operator what was lost.
type SkipCounter struct{ n atomic.Int64 }

// Count is the number of events reported so far.
func (c *SkipCounter) Count() int64 { return c.n.Load() }

// WithSkipCounter returns a context that carries the counter: an exporter that is called with it reports its skipped
// events with [ReportSkipped].
func WithSkipCounter(ctx context.Context, counter *SkipCounter) context.Context {
	return context.WithValue(ctx, skipCounterKey{}, counter)
}

// ReportSkipped tells the caller of Export that n events of the call were skipped and will never be delivered. It does
// nothing when the context has no counter.
func ReportSkipped(ctx context.Context, n int) {
	if counter, ok := ctx.Value(skipCounterKey{}).(*SkipCounter); ok && n > 0 {
		counter.n.Add(int64(n))
	}
}
