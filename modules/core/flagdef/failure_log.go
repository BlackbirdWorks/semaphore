package flagdef

import (
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// failureLogBudget is how many failed queries a Service logs in one second. A context can make a rule fail at will, so
// a line for every failing evaluation would let a caller fill the log; the rest of the second is counted, and the
// first line of the next second says how many were left out.
const failureLogBudget = 5

// failureBudget admits the first failureLogBudget failures of each second and counts the others.
type failureBudget struct {
	second  atomic.Int64
	used    atomic.Int64
	dropped atomic.Int64
}

// admit reports whether the failure at now may be logged, and how many failures the second before left out.
func (b *failureBudget) admit(now time.Time) (bool, int64) {
	var left int64

	sec := now.Unix()
	if seen := b.second.Load(); seen != sec && b.second.CompareAndSwap(seen, sec) {
		b.used.Store(0)

		left = b.dropped.Swap(0)
	}

	if b.used.Add(1) > failureLogBudget {
		b.dropped.Add(1)

		return false, 0
	}

	return true, left
}

// failureAttrs is the attributes of the log line of a query that could not be evaluated, with attrs first, or false
// when the Service has used its budget of the second. The line names the flag, the rule and the size of the query,
// never the query or the context: both are content, see queryAttr.
func (q *queryContext) failureAttrs(query string, attrs ...any) ([]any, bool) {
	admitted, left := q.svc.failures.admit(clock.Now())
	if !admitted {
		return nil, false
	}

	attrs = append(attrs, q.queryAttr(query))
	if left > 0 {
		attrs = append(attrs, slog.Int64("suppressed", left))
	}

	return attrs, true
}
