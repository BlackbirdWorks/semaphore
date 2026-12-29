package resolver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/calldecision"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// segmentResult is how a call went for the lookups of one segment.
type segmentResult struct {
	sst     *segState
	flt     *flight
	gen     uint64
	total   int
	unknown int
}

// leave gives the place of the call back, once. Only the goroutine of the call uses it after it started.
func (c *call) leave() {
	if c.gate != nil {
		c.gate.release()
		c.gate = nil
	}
}

// run is the shared call to the store.
func (r *Resolver) run(shared *call, leaders []leader) {
	defer r.wg.Done()
	defer shared.cancel()
	defer shared.leave() // a panic of the resolver itself frees the place too

	if panicguard.Call(shared.ctx, "segment resolver run", func() {
		r.runGuarded(shared, leaders)
	}) != nil {
		// Ensure every flight's done channel closes if internal settle/deliver panics so waiters never hang.
		for i := range leaders {
			lead := &leaders[i]

			lead.sst.mu.Lock()
			if lead.sst.flights[lead.key] == lead.flt {
				delete(lead.sst.flights, lead.key)
			}

			lead.sst.mu.Unlock()

			if lead.sst.brk != nil {
				lead.sst.brk.Record(lead.gen, breaker.Neutral, time.Time{})
			}

			select {
			case <-lead.flt.done:
			default:
				if lead.flt.err == nil {
					lead.flt.err = ErrProviderPanic
				}

				close(lead.flt.done)
			}
		}
	}
}

func (r *Resolver) runGuarded(shared *call, leaders []leader) {
	// A store that ignores its context keeps running after the deadline: it is a failure of the store from the moment
	// it is overdue, not when (if ever) it returns, so that the breaker stops the new calls while the stuck ones are
	// still out. The breaker is told before the counter moves, so a reader that sees the counter sees the failure
	// too. The store's return and the deadline are decided under one lock (see callState).
	state := &calldecision.Decision{}
	fired := make(chan struct{})
	stop := context.AfterFunc(shared.waitCtx, func() {
		defer close(fired)

		state.Expire(func() {
			r.settleOverdue(shared.ctx, leaders, r.now())
			r.overdue.Add(1)
		})
	})

	sub := make([]segment.Lookup, len(leaders))
	for i := range leaders {
		sub[i] = segment.Lookup{Segment: leaders[i].sst.name, ID: leaders[i].key}
	}

	callErr := r.call(shared.ctx, sub)

	// the call is over: its place is free before a waiter has its answer
	shared.leave()

	late := r.disarm(state, stop, fired)

	if errors.Is(callErr, ErrProviderPanic) {
		// a store that panicked is not trusted: nothing it set counts
		for i := range sub {
			sub[i].State = segment.Unknown
		}
	} else if callErr != nil {
		callErr = &StoreError{Err: callErr}
	}

	now := r.now()

	neutral := r.settle(shared.ctx, leaders, sub, callErr, now, late)

	defer r.confirmNotLoaded(shared.ctx, neutral, now) // after the answers are delivered: it holds nobody back

	deliver(leaders, sub, callErr, now)
}

// deliver hands the answers of the call to the flights: it gives each waiter its answer, and writes the cache only
// for the flights that the call still owns.
func deliver(leaders []leader, sub []segment.Lookup, callErr error, now time.Time) {
	for i := range leaders {
		lead := &leaders[i]
		state := sub[i].State

		if !state.Valid() {
			state = segment.Unknown
		}

		lead.flt.state = state
		lead.flt.absent = state == segment.Unknown && callErr == nil && sub[i].Absent

		if state == segment.Unknown {
			lead.flt.err = callErr
		}

		lead.sst.mu.Lock()

		// The call writes the cache only while it still owns its flight, checked under the lock of the write. A flight
		// that Invalidate or an expired deadline detached has been replaced (or has been replaced and finished): its
		// late result settles its own waiters and writes nothing, so it cannot overwrite a fresher answer.
		owned := lead.sst.flights[lead.key] == lead.flt
		if owned {
			delete(lead.sst.flights, lead.key)
		}

		if owned && lead.sst.cache != nil && lead.sst.epoch.Load() == lead.flt.epoch {
			lead.sst.cache.Put(lead.key, state, now)
		}

		lead.sst.mu.Unlock()

		close(lead.flt.done)
	}
}

// settle tells the breaker of each segment of the call how it went. A segment failed when the call failed and left
// one of its lookups unanswered. When the store replied without error and every lookup of a segment is Unknown, the
// segment is not loaded: that is neither a success nor a failure of the store, and the segment is not asked again
// for a while.
func (r *Resolver) settle(
	ctx context.Context,
	leaders []leader,
	sub []segment.Lookup,
	callErr error,
	now time.Time,
	late bool,
) []*segmentResult {
	var results []segmentResult

	for i := range leaders {
		res := resultOf(&results, leaders[i])

		res.total++

		if !sub[i].State.Valid() || sub[i].State == segment.Unknown {
			res.unknown++
		}
	}

	var neutral []*segmentResult

	failed := false

	for i := range results {
		res := &results[i]
		verdict := breaker.Success

		switch {
		case res.unknown == 0:
		case errors.Is(callErr, context.Canceled):
			// the call ended because the caller left: it says nothing of the store
			verdict = breaker.Neutral
		case callErr != nil:
			verdict = failureOf(callErr)
			failed = true
		case res.unknown == res.total:
			verdict = breaker.Neutral

			neutral = append(neutral, res)
		}

		// a call that was overdue was counted as a failure when it became overdue: its late result counts once
		if res.sst.brk != nil && !late {
			r.emit(ctx, res.sst, res.sst.brk.Record(res.gen, verdict, now))
		}
	}

	// a call that was overdue was counted when it became overdue
	if failed && !late {
		r.storeFailed()
	}

	return neutral
}

// failureOf is the outcome of a failed call: an answer with an error, or no answer in time.
func failureOf(callErr error) breaker.Outcome {
	if errors.Is(callErr, context.DeadlineExceeded) || errors.Is(callErr, os.ErrDeadlineExceeded) {
		return breaker.TimedOut
	}

	return breaker.Failure
}

// settleOverdue records a failure for each segment of a call that passed its timeout without returning.
func (r *Resolver) settleOverdue(ctx context.Context, leaders []leader, now time.Time) {
	// this runs on the goroutine of the deadline, where nothing else recovers: a panic of the observer is logged and
	// goes no further
	lineCtx := r.lineContext(ctx)

	panicguard.Run(lineCtx, "segment store failure observer", r.storeFailed)

	var seen []*segState

	for i := range leaders {
		sst := leaders[i].sst
		if sst.brk == nil || slices.Contains(seen, sst) {
			continue
		}

		seen = append(seen, sst)

		change := sst.brk.Record(leaders[i].gen, breaker.TimedOut, now)

		panicguard.Run(lineCtx, "segment breaker observer", func() { r.emit(ctx, sst, change) })
	}
}

// resultOf returns the result of the segment of a leader, and adds it when it is the first lookup of that segment.
func resultOf(results *[]segmentResult, lead leader) *segmentResult {
	for j := range *results {
		if (*results)[j].sst == lead.sst {
			return &(*results)[j]
		}
	}

	*results = append(*results, segmentResult{sst: lead.sst, flt: lead.flt, gen: lead.gen})

	return &(*results)[len(*results)-1]
}

// confirmNotLoaded asks the store, through the optional Existencer of the seam, about the segments whose lookups all
// came back Unknown without an error. A segment is remembered as not loaded only when the store says so itself
// (NotMember): an unanswered lookup alone says nothing about the segment. A store without Existencer is never
// inferred about.
func (r *Resolver) confirmNotLoaded(ctx context.Context, neutral []*segmentResult, now time.Time) {
	existencer := r.store().Capabilities().Existencer
	if existencer == nil || len(neutral) == 0 {
		return
	}

	// at most one check in flight per segment: a lookup that finds one running skips its own, so a store that hangs
	// in Exists leaves one overdue check for the segment, not one for each lookup. The check ends when the store
	// returns, not at its deadline.
	claimed := make([]*segmentResult, 0, len(neutral))
	names := make([]string, 0, len(neutral))

	for _, res := range neutral {
		if res.sst.claimExists() {
			claimed = append(claimed, res)
			names = append(names, res.sst.name)
		}
	}

	if len(claimed) == 0 {
		return
	}

	answers, err := r.existsCall(ctx, existencer, names)

	for _, res := range claimed {
		res.sst.releaseExists()
	}

	if err != nil || len(answers) != len(claimed) {
		return // an unsuccessful check (an error, a panic, a timeout) says nothing about the segments
	}

	for i, res := range claimed {
		if answers[i] == segment.NotMember {
			rememberNotLoaded(res, now)
		}
	}
}

// claimExists reports whether the caller may run the existence check of the segment: false when one is in flight.
func (s *segState) claimExists() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.existsBusy {
		return false
	}

	s.existsBusy = true

	return true
}

// releaseExists ends the claim of claimExists.
func (s *segState) releaseExists() {
	s.mu.Lock()
	s.existsBusy = false
	s.mu.Unlock()
}

// existsCall asks the store through Exists under the call timeout, with the same accounting as a lookup: a check that
// ignores its deadline counts as overdue until it returns, so it counts toward MaxOverdue, and it is guarded against
// a panic.
func (r *Resolver) existsCall(
	ctx context.Context, existencer segment.Existencer, names []string,
) ([]segment.State, error) {
	base := context.WithoutCancel(ctx)

	callCtx, callCancel := segment.WithBudget(base, cmp.Or(r.opts.ExistsTimeout, r.timeout))
	defer callCancel()

	deadline, _ := callCtx.Deadline()

	waitCtx, waitCancel := context.WithDeadline(base, deadline.Add(DefaultWaitGrace))
	defer waitCancel()

	state := &calldecision.Decision{}
	fired := make(chan struct{})
	stop := context.AfterFunc(waitCtx, func() {
		defer close(fired)

		state.Expire(func() { r.overdue.Add(1) })
	})

	var answers []segment.State

	err := r.guard(callCtx, func() error {
		var existsErr error

		answers, existsErr = existencer.Exists(callCtx, names)
		if existsErr != nil {
			return fmt.Errorf("check existence: %w", existsErr)
		}

		return nil
	})

	if late := r.disarm(state, stop, fired); late {
		return nil, ErrWaiting // an answer that came after the deadline says nothing
	}

	return answers, err
}

// rememberNotLoaded makes the segment skip the store for the negative TTL, unless Invalidate ran meanwhile.
func rememberNotLoaded(res *segmentResult, now time.Time) {
	res.sst.mu.Lock()
	defer res.sst.mu.Unlock()

	if res.sst.epoch.Load() == res.flt.epoch {
		res.sst.notLoadedUntil = now.Add(res.sst.opts.NegativeTTL)
	}
}

func (r *Resolver) report(
	ctx context.Context,
	lookups []segment.Lookup,
	obs *CallObservation,
	accs *segAccs,
	err error,
	start time.Time,
	tally *Tally,
) {
	for i := range lookups {
		switch {
		case lookups[i].State == segment.Unknown && lookups[i].Absent:
			// a segment that does not exist, with missingKey unknown: the store is healthy, so it is not a failure
			obs.Absent++

			r.noteAbsent(ctx, lookups[i].Segment, true)
		case lookups[i].State == segment.Unknown:
			obs.Unknown++
			accs.of(lookups[i].Segment).unknown++
		default:
			r.noteAbsent(ctx, lookups[i].Segment, false)
		}
	}

	for i := range accs.n {
		if r.observer == nil {
			break
		}

		acc := &accs.items[i]
		r.observer.ObserveSegment(SegmentObservation{
			Segment: acc.name, Lookups: acc.lookups, Hits: acc.hits, Misses: acc.misses,
			Coalesced: acc.coalesced, Unknown: acc.unknown, Failure: acc.reason,
		})
	}

	obs.Duration = r.now().Sub(start)
	// a caller that left is not a failure of the store: it is counted in the unknown lookups, as waiting
	obs.Failed = err != nil && (!accs.gone || accs.storeFault)

	if tally != nil {
		tally.add(obs)
	}

	if r.observer != nil {
		r.observer.ObserveCall(*obs)
	}
}
