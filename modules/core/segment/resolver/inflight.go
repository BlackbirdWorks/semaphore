package resolver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
)

const (
	flightAnswered flightVerdict = iota
	flightTimedOut
	callerGone
)

// Inflight is a call of [Resolver.Begin] that waits for the store.
type Inflight struct {
	start   time.Time
	refusal error
	res     *Resolver
	tally   *Tally
	lookups []segment.Lookup
	pend    []pending
	accs    segAccs
	obs     CallObservation
}

// decision is what the breaker of a segment said to this call.
type decision struct {
	sst     *segState
	gen     uint64
	refused breaker.Refusal
	ok      bool
}

// gatePlace is what one registration got at the gate of the connection: one place for its one call to the store.
type gatePlace struct {
	asked, held bool
}

// flightVerdict is how the wait for one flight ended.
type flightVerdict uint8

// Begin is the first half of [Resolver.Contains]: it answers the lookups that the cache has and starts the call to the
// store for the others, without waiting for it. It returns nil when the call does not wait (every lookup was answered,
// or the call failed before the store): the call is complete and the error is its result. Otherwise the Inflight is the
// rest of the call: Wait ends it and returns its result, and must be called once, with the same context. Starting the
// calls of several resolvers first and waiting for them afterwards makes the wait the longest of the calls, not their
// sum, and a call that every cache answered costs no goroutine. The lookups are not empty.
func (r *Resolver) Begin(ctx context.Context, lookups []segment.Lookup) (*Inflight, error) {
	start := r.now()

	// a state that the caller left in the slice never survives a failure
	for i := range lookups {
		lookups[i].State = segment.Unknown
	}

	obs := CallObservation{Lookups: len(lookups)}

	var accs segAccs

	r.admit.RLock()

	if r.closed {
		r.admit.RUnlock()

		return nil, ErrClosed
	}

	pend, refusal, err := r.prepare(ctx, lookups, start, &obs, &accs)

	r.admit.RUnlock()

	if err == nil && waits(pend) {
		return &Inflight{
			res: r, start: start, lookups: lookups, pend: pend, refusal: refusal, obs: obs, accs: accs,
			tally: tallyOf(ctx),
		}, nil
	}

	if err == nil && len(pend) > 0 {
		// every lookup was refused (an open breaker): there is no flight to wait for
		err = refusal
	}

	if tally := tallyOf(ctx); r.observer != nil || tally != nil {
		r.report(ctx, lookups, &obs, &accs, err, start, tally)
	}

	return nil, err
}

// waits reports whether one of the lookups has a flight to wait for.
func waits(pend []pending) bool {
	return slices.ContainsFunc(pend, func(pnd pending) bool { return pnd.flt != nil })
}

// Wait is the second half of [Resolver.Contains]: it waits for the store and returns the result of the call.
func (in *Inflight) Wait(ctx context.Context) error {
	err := waitFor(ctx, in.lookups, in.pend, &in.accs)
	if err == nil && in.refusal != nil {
		err = in.refusal
	}

	if in.res.observer != nil || in.tally != nil {
		in.res.report(ctx, in.lookups, &in.obs, &in.accs, err, in.start, in.tally)
	}

	return err
}

// waitFor reads the answers of the flights. Each lookup waits for its own flight, until the context of the caller
// ends or the call of that flight passes its own timeout (whether or not the store honours its context): a flight
// that times out leaves its lookups Unknown and the others go on waiting for theirs. An answer that is already there
// wins over a context that ended too.
func waitFor(ctx context.Context, lookups []segment.Lookup, pend []pending, accs *segAccs) error {
	var storeErrs, waitErrs []error

	for i := range pend {
		pnd := &pend[i]
		if pnd.flt == nil {
			continue
		}

		verdict := awaitFlight(ctx, pnd.flt)

		switch verdict {
		case flightAnswered:
			lookups[pnd.idx].State = pnd.flt.state
			lookups[pnd.idx].Absent = pnd.flt.absent

			storeErrs = accountAnswer(accs, pnd, storeErrs)
		case flightTimedOut:
			accs.storeFault = true

			accs.of(pnd.sst.name).mark(ReasonTimeout)

			waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, pnd.flt.call.waitCtx.Err()))
		case callerGone:
			accs.gone = true

			accs.of(pnd.sst.name).mark(ReasonWaiting)

			waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, ctx.Err()))

			// the caller is gone: what is already known of the others is kept, and so are the causes, whatever the order
			if pnd.flt.call.waitCtx.Err() != nil {
				accs.storeFault = true

				waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, pnd.flt.call.waitCtx.Err()))
			}

			storeErrs, waitErrs = keepAnswered(lookups, pend[i+1:], accs, storeErrs, waitErrs)

			return joinCauses(storeErrs, waitErrs)
		}
	}

	return joinCauses(storeErrs, waitErrs)
}

// isTimeout reports whether a store ended a call at a deadline: its own timeout or the one of the shared call.
func isTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded)
}

// appendOnce adds an error unless the same one is there: the lookups of a call share its error.
func appendOnce(errs []error, err error) []error {
	if slices.Contains(errs, err) {
		return errs
	}

	return append(errs, err)
}

// joinCauses joins every cause, the errors of the store first and then the waits, so that a caller can detect each
// of them with [errors.Is] whatever the order of its lookups.
func joinCauses(storeErrs, waitErrs []error) error {
	return errors.Join(append(slices.Clone(storeErrs), waitErrs...)...)
}

// accountAnswer records what the answer of a flight that is done says: a call that the store ended because its caller
// left is no fault of the store; any other error is one, and a reply without an answer is unanswered. It returns
// storeErrs with the error of the flight, when it has one.
func accountAnswer(accs *segAccs, pnd *pending, storeErrs []error) []error {
	acc := accs.of(pnd.sst.name)

	switch {
	case errors.Is(pnd.flt.err, context.Canceled):
		// the store ended the call because its caller left (a shutdown): the store did nothing wrong
		accs.gone = true

		acc.mark(ReasonWaiting)

		storeErrs = appendOnce(storeErrs, pnd.flt.err)
	case pnd.flt.err != nil:
		accs.storeFault = true

		if isTimeout(pnd.flt.err) {
			acc.mark(ReasonTimeout) // the store gave up at its own deadline
		} else {
			acc.mark(ReasonStore)
		}

		storeErrs = appendOnce(storeErrs, pnd.flt.err)
	case pnd.flt.state == segment.Unknown && !pnd.flt.absent:
		acc.mark(ReasonUnanswered) // the store replied without an answer for it
	}

	return storeErrs
}

// keepAnswered sets the lookups whose flights are already done: the caller leaves, and what it has keeps its answer.
// It accounts them as flights that were waited for are, and returns the errors with the causes of the other flights:
// the error of a flight that completed with one, and the timeout of a flight that is past its deadline (a fault of
// the store). A flight that is neither is a lookup that the caller left behind.
func keepAnswered(
	lookups []segment.Lookup, rest []pending, accs *segAccs, storeErrs, waitErrs []error,
) ([]error, []error) {
	for i := range rest {
		pnd := &rest[i]
		if pnd.flt == nil {
			continue
		}

		switch {
		case isDone(pnd.flt):
			lookups[pnd.idx].State = pnd.flt.state
			lookups[pnd.idx].Absent = pnd.flt.absent

			storeErrs = accountAnswer(accs, pnd, storeErrs)
		case pnd.flt.call.waitCtx.Err() != nil:
			accs.storeFault = true

			accs.of(pnd.sst.name).mark(ReasonTimeout)

			waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, pnd.flt.call.waitCtx.Err()))
		default:
			accs.of(pnd.sst.name).mark(ReasonWaiting)
		}
	}

	return storeErrs, waitErrs
}

// awaitFlight waits for a flight, and tells how the wait ended: a flight that timed out ended with the wait context of
// its call (DefaultWaitGrace past the call deadline), a caller that is gone with its own context.
func awaitFlight(ctx context.Context, flt *flight) flightVerdict {
	if isDone(flt) {
		return flightAnswered
	}

	select {
	case <-flt.done:
		return flightAnswered
	case <-ctx.Done():
		if isDone(flt) {
			return flightAnswered // the answer came together with the end of the context
		}

		return callerGone
	case <-flt.call.waitCtx.Done():
		if isDone(flt) {
			return flightAnswered
		}

		return flightTimedOut
	}
}

func isDone(flt *flight) bool {
	select {
	case <-flt.done:
		return true
	default:
		return false
	}
}
