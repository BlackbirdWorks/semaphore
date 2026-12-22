package flagdef

import (
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// failureLogBudget is how many failed queries a Service logs in one second. A context can make a rule fail at will, so
// a line for every failing evaluation would let a caller fill the log; the rest of the second is counted, and the
// first line of the next second says how many were left out.
const failureLogBudget = 5

// failureBudget admits the first failureLogBudget failures of each second and counts the others. It is touched only
// by a failing evaluation, never by a successful one; the lock keeps the count of a second exact when goroutines
// meet at the turn of the second. The second is measured on the elapsed-time reading of the clock, so a step of the
// system clock (back or forward) neither mutes the log until the date catches up nor opens a second early.
type failureBudget struct {
	window  clock.Mark
	used    int64
	dropped int64
	mu      sync.Mutex
}

// admit reports whether a failure now may be logged, and how many failures the second before left out.
func (b *failureBudget) admit() (bool, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	var left int64

	if b.window.IsZero() || clock.Since(b.window) >= time.Second {
		b.window = clock.Start()
		b.used = 0
		left = b.dropped
		b.dropped = 0
	}

	if b.used >= failureLogBudget {
		b.dropped++

		return false, 0
	}

	b.used++

	return true, left
}

// failureAttrs is the attributes of the log line of a query that could not be evaluated, with attrs first, or false
// when the Service has used its budget of the second. The line names the flag, the rule and the size of the query,
// never the query or the context: both are content, see queryAttr.
func (q *queryContext) failureAttrs(query string, attrs ...any) ([]any, bool) {
	if !q.svc.logger.Enabled(q.logContext(), slog.LevelError) {
		return nil, false
	}

	admitted, left := q.svc.failures.admit()
	if !admitted {
		return nil, false
	}

	attrs = append(attrs, q.queryAttr(query))
	if left > 0 {
		attrs = append(attrs, slog.Int64("suppressed", left))
	}

	return attrs, true
}
