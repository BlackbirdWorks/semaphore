package segmentcall

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// CallerErr is the error of the context of the caller. The end of the budget of the relay ([segment.IsBudget]) is not
// one: the relay bounds the call, so a store that did not answer in time is a timeout of the store, never an affair of
// the caller.
func CallerErr(ctx context.Context) error {
	err := ctx.Err()
	if err == nil || (segment.IsBudget(ctx) && errors.Is(err, context.DeadlineExceeded)) {
		return nil
	}

	return fmt.Errorf("caller context ended: %w", err)
}

// CallOf builds the [Call] of a call from its contexts: ctx is the one of the caller, callCtx the one that holds the
// timeout of the provider. CallerBound is set when the deadline of the caller is no later than the one of the call and
// has passed (the socket reports that instant at the earliest, so an earlier error is the store's). A budget of the
// relay is never the caller's.
func CallOf(ctx, callCtx context.Context, closed bool) Call {
	call := Call{Caller: CallerErr(ctx), Timer: callCtx.Err(), Closed: closed}

	if segment.IsBudget(ctx) {
		return call
	}

	callerDl, hasCaller := ctx.Deadline()
	callDl, hasCall := callCtx.Deadline()

	//nolint:forbidigo // compares against Go runtime clock used by ctx.Deadline
	call.CallerBound = hasCaller && hasCall && !callerDl.After(callDl) && !time.Now().Before(callerDl)

	return call
}

// CallerDeadlineOf tells whether the deadline of the caller has ended the call: its context says so, or the deadline
// passed before the context reported it (see [CallOf], which classifies that window as the caller's). The end of a
// budget of the relay is never the caller's.
func CallerDeadlineOf(ctx context.Context) bool {
	err := CallerErr(ctx)
	if err != nil {
		return CallerDeadline(err)
	}

	if segment.IsBudget(ctx) {
		return false
	}

	deadline, ok := ctx.Deadline()

	//nolint:forbidigo // compares against Go runtime clock used by ctx.Deadline
	return ok && !time.Now().Before(deadline)
}
