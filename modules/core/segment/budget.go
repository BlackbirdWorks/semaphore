package segment

import (
	"context"
	"time"
)

type budgetKey struct{}

// WithBudget is [context.WithTimeout] for a call that the relay itself bounds in time: the deadline is the relay's own
// budget for the call to the store, not a deadline of the client that asked. A provider reads it with [IsBudget]: a
// store that does not answer by that deadline is too slow (a timeout of the store), where a deadline of the client is
// the client's affair.
func WithBudget(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	bounded, cancel := context.WithTimeout(ctx, timeout)
	deadline, _ := bounded.Deadline()

	return context.WithValue(bounded, budgetKey{}, deadline), cancel
}

// IsBudget tells whether the deadline of ctx is the budget that [WithBudget] set. A deadline set on a context made
// from it, earlier than the budget, is not.
func IsBudget(ctx context.Context) bool {
	budget, marked := ctx.Value(budgetKey{}).(time.Time)
	deadline, bounded := ctx.Deadline()

	return marked && bounded && deadline.Equal(budget)
}
