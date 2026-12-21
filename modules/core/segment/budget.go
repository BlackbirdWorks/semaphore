package segment

import (
	"context"
	"time"
)

type budgetKey struct{}

// WithBudget is [context.WithTimeout] for a call that the relay itself bounds in time: the deadline is the relay's own
// budget for the call to the store, not a deadline of the client that asked. A provider reads it with [IsBudget]: a
// store that does not answer by that deadline is too slow (a timeout of the store), where a deadline of the client is
// the client's affair. Where the relay calls it: the resolver bounds a lookup on a context without the caller's
// deadline (it is made with [context.WithoutCancel]), so the budget is the only deadline there; the version refresh
// passes the context of its caller, whose earlier deadline keeps its owner.
func WithBudget(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	//nolint:forbidigo // matches Go runtime clock used by context.WithDeadline
	deadline := time.Now().Add(timeout)
	bounded, cancel := context.WithDeadline(ctx, deadline)

	// an earlier deadline of the parent wins: it keeps its owner (a budget of an outer layer is marked already, the
	// deadline of a caller is not), so this budget is marked only when its own instant is the deadline
	if effective, _ := bounded.Deadline(); !effective.Equal(deadline) {
		return bounded, cancel
	}

	return context.WithValue(bounded, budgetKey{}, deadline), cancel
}

// IsBudget tells whether the deadline of ctx is the budget that [WithBudget] set. A deadline of a caller that is
// earlier than the budget is not, also when the budget is marked below it.
func IsBudget(ctx context.Context) bool {
	budget, marked := ctx.Value(budgetKey{}).(time.Time)
	deadline, bounded := ctx.Deadline()

	return marked && bounded && deadline.Equal(budget)
}
