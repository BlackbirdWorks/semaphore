package valkeysegment

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// reviveGap is the least time between the end of one reconnect and the start of the next: a store that refuses the
// connection at once is tried about four times a second, not once for each lookup that fails.
const reviveGap = 250 * time.Millisecond

// reviveAfterFailures is the number of lookups in a row that fail for a store that does not answer, before the first
// reconnect: one is a slow answer or a cut that the next lookup opens again by itself, two are a connection that the
// lookups cannot open (a reconnect also puts a second command on the connection, which makes valkey-go start its
// background pipelining, so a store that merely timed out once gets none).
const reviveAfterFailures = 2

// maxJoinedDialRetries caps immediate retries when reconnectLoop joins a dying dial started by an earlier lookup
// whose shorter deadline expired before reconnectCtx did.
const maxJoinedDialRetries = 2

// reconnectState is what the provider keeps for its reconnect, see reviveAfter.
type reconnectState struct {
	// stop is closed when Shutdown begins: a reconnect in flight ends then.
	stop chan struct{}
	// run is the reconnect that runs, nil when none does: one at a time.
	run atomic.Pointer[revival]
	// epoch is the zero of end; end is the end of the last reconnect in nanoseconds since epoch, zero for none yet.
	epoch time.Time
	end   atomic.Int64
	// bound is the time that one reconnect may take (the connect timeout).
	bound time.Duration
	// streak is the number of lookups in a row that failed for a store that did not answer.
	streak   atomic.Uint32
	stopOnce sync.Once
}

// revival is one reconnect in flight; done is closed when it has ended.
type revival struct {
	done chan struct{}
	// down is the shards whose connection the reconnect opens again, nil for every shard (not a cluster, or the shards
	// are not known): the calls of the other shards do not wait for it.
	down atomic.Pointer[downShards]
}

// ReconnectStats counts the background reconnects of the providers that share it. The zero value is ready.
type ReconnectStats struct {
	started, succeeded, failed atomic.Uint64
}

// Reconnects implements [segment.ReconnectReporter].
func (p *Provider) Reconnects() segment.Reconnects { return p.reconnects.Snapshot() }

// reviveAfter makes the client open a lost connection under the connect timeout instead of the lookup timeout.
// valkey-go opens a lost connection inside the first command that needs one and runs the whole handshake (dial, TLS,
// login) under the context of that command. With a lookup timeout shorter than the handshake (10 ms against a TLS
// login to a managed store) every lookup cancelled the handshake of the one before, and the store stayed down for ever
// although it was up. A lookup that failed for a store that did not answer in time or was unreachable therefore starts
// one reconnect in the background: the same lookups again, so that the same kind of connection is opened that the
// lookups use (the shared one, or a pooled one for a transaction), under the connect timeout and on a context that
// the caller cannot cancel. The next lookups find the connection or wait for the one that is opening, and end at their
// own timeout. One reconnect runs at a time, at least reviveGap after the last one ended, and it ends with Shutdown.
func (p *Provider) reviveAfter(ctx context.Context, lookups []segment.Lookup, failure Class) {
	if failure == ClassNone {
		p.revive.streak.Store(0)

		return
	}

	if failure != ClassTimeout && failure != ClassUnavailable {
		return
	}

	if p.closed.Load() {
		return // a call that was in flight when Shutdown began opens nothing again
	}

	if p.revive.streak.Add(1) < reviveAfterFailures {
		return
	}

	if p.revive.run.Load() != nil {
		return
	}

	if last := p.revive.end.Load(); last != 0 && int64(p.now().Sub(p.revive.epoch)) < last+int64(reviveGap) {
		return
	}

	run := &revival{done: make(chan struct{})}
	again := p.failedLookups(lookups)
	p.scopeReconnect(run, again)

	if !p.revive.run.CompareAndSwap(nil, run) {
		return
	}

	// a reconnect that ended between the check of the gap and the claim: the gap has not passed, give the claim back
	if last := p.revive.end.Load(); last != 0 && int64(p.now().Sub(p.revive.epoch)) < last+int64(reviveGap) {
		p.revive.run.Store(nil)
		close(run.done)

		return
	}

	p.inflight.Add() // the call that starts it is in flight still: Shutdown waits for the reconnect, which ends with it

	own := logctx.With(context.WithoutCancel(ctx), p.logger) // the logger of the relay when there is one

	panicguard.Go(own, "valkey segment reconnect", func() {
		defer p.inflight.Done()
		defer p.endRevival(run)

		// background work: a root span of its own, never a child of the request that started it
		spanName, spanOpts := tracing.Background(tracing.ComponentSegments, "reconnect")

		spanCtx, span := p.tracing.Tracer().Start(own, spanName, spanOpts...)
		defer span.End()

		p.reconnect(spanCtx, run, again)
	})
}

// failedLookups returns the unanswered valid lookups of a call so a reconnect scopes to and replays only shards that
// failed, leaving healthy shards that already answered out of run.down.
func (p *Provider) failedLookups(lookups []segment.Lookup) []segment.Lookup {
	var failed []segment.Lookup

	for i := range lookups {
		lookup := lookups[i]
		if lookup.State != segment.Unknown || lookup.Absent {
			continue
		}

		cfg := p.segs[lookup.Segment]
		if cfg == nil || len(lookup.ID) > p.maxID || (cfg.layout == LayoutKeys && lookup.ID == "") {
			continue
		}

		failed = append(failed, lookup)
	}

	if len(failed) == 0 {
		return slices.Clone(lookups)
	}

	return failed
}

// endRevival ends the reconnect: the time of its end starts the gap, then the lookups that wait for it go on.
func (p *Provider) endRevival(run *revival) {
	p.revive.end.Store(int64(p.now().Sub(p.revive.epoch)) + 1)
	p.revive.run.Store(nil)
	close(run.done)
}

// lookupWithReconnect runs a lookup while cooperating with any cluster reconnect in flight. When a batch mixes healthy
// shards and shards that are reopening, the healthy lookups run immediately and only the held lookups wait for the
// reconnect within the remaining timeout budget.
func (p *Provider) lookupWithReconnect(
	ctx context.Context,
	lookups []segment.Lookup,
	obs *Observation,
	started clock.Mark,
) error {
	run := p.revive.run.Load()
	if run == nil {
		return p.lookup(ctx, lookups, obs, p.timeout)
	}

	// a call that needs no store operation (an unknown segment, an id that is too long or empty) has nothing to wait for
	steps := p.plan(lookups, &Observation{})
	if len(steps) == 0 {
		return p.lookup(ctx, lookups, obs, p.timeout)
	}

	cmds := p.commands(lookups, steps)
	if split, mixed := p.splitHeld(run, lookups, steps, cmds); mixed {
		return p.lookupMixedReconnect(ctx, lookups, split, obs, started)
	}

	left, end := p.holdBack(ctx, cmds)
	if end == heldNot {
		return p.lookup(ctx, lookups, obs, left)
	}

	return heldEndError(end, len(lookups), obs)
}

func (p *Provider) lookupMixedReconnect(
	ctx context.Context,
	lookups []segment.Lookup,
	split heldSplit,
	obs *Observation,
	started clock.Mark,
) error {
	readyLookups := pickLookups(lookups, split.readyIdx)

	var readyObs Observation

	readyErr := p.lookup(ctx, readyLookups, &readyObs, p.timeout)
	copyLookups(lookups, split.readyIdx, readyLookups)

	heldLookups := pickLookups(lookups, split.heldIdx)

	var heldObs Observation

	heldErr := p.lookupHeldSubset(ctx, heldLookups, split.heldCmds, &heldObs, p.timeout-clock.Since(started))
	copyLookups(lookups, split.heldIdx, heldLookups)

	return mergeSplitResults(obs, len(lookups), &readyObs, &heldObs, readyErr, heldErr)
}

func (p *Provider) lookupHeldSubset(
	ctx context.Context,
	lookups []segment.Lookup,
	cmds []valkey.Completed,
	obs *Observation,
	rem time.Duration,
) error {
	if ctx.Err() != nil {
		return p.canceledError(ctx, lookups, obs)
	}

	if rem <= 0 {
		return heldEndError(heldTimeout, len(lookups), obs)
	}

	left, end := p.holdBackFor(ctx, cmds, rem)
	if end == heldNot {
		return p.lookup(ctx, lookups, obs, left)
	}

	return heldEndError(end, len(lookups), obs)
}

func heldEndError(end holdEnd, count int, obs *Observation) error {
	obs.Unknown = count

	if end == heldStopped {
		obs.Failure = ClassCanceled

		return &LookupError{Class: ClassCanceled, Failed: count, Total: count}
	}

	obs.Failure = ClassTimeout

	return &LookupError{Class: ClassTimeout, Failed: count, Total: count}
}

func pickLookups(lookups []segment.Lookup, idx []int) []segment.Lookup {
	out := make([]segment.Lookup, len(idx))
	for i, pos := range idx {
		out[i] = lookups[pos]
	}

	return out
}

func copyLookups(dst []segment.Lookup, idx []int, src []segment.Lookup) {
	for i, pos := range idx {
		dst[pos].State = src[i].State
		dst[pos].Absent = src[i].Absent
	}
}

func mergeSplitResults(
	obs *Observation,
	total int,
	readyObs, heldObs *Observation,
	readyErr, heldErr error,
) error {
	obs.Answered = readyObs.Answered + heldObs.Answered
	obs.Oversized = readyObs.Oversized + heldObs.Oversized
	obs.Unknown = total - obs.Answered
	obs.RoundTrips = readyObs.RoundTrips + heldObs.RoundTrips

	var (
		failed         int
		class          Class
		callerDeadline bool
	)

	for _, err := range [2]error{readyErr, heldErr} {
		if err == nil {
			continue
		}

		var lookupErr *LookupError
		if !errors.As(err, &lookupErr) {
			return err
		}

		failed += lookupErr.Failed
		if lookupErr.Class != ClassNone && (class == ClassNone || lookupErr.Class < class) {
			class = lookupErr.Class
			callerDeadline = lookupErr.CallerDeadline
		} else if lookupErr.Class == class && lookupErr.CallerDeadline {
			callerDeadline = true
		}
	}

	if failed == 0 {
		return nil
	}

	obs.Failure = class

	return &LookupError{Class: class, CallerDeadline: callerDeadline, Failed: failed, Total: total}
}

// reconnect sends the commands of a call under the connect timeout, and drops the answers: the call is the means to
// open the connection that a lookup of the same shape needs. It counts the reconnect and writes one line when it starts
// and one when it ends: it runs one at a time and at least reviveGap apart, so a store that stays down writes about
// four lines of each a second at most while it is down (see the metric of the reconnects for the rate).
func (p *Provider) reconnect(ctx context.Context, run *revival, lookups []segment.Lookup) {
	log := logctx.From(ctx)
	started := clock.Start()

	p.reconnects.started.Add(1)
	log.LogAttrs(ctx, slog.LevelInfo, "segment store: opening the lost connection again",
		slog.Duration("bound", p.revive.bound))

	if p.reconnectLoop(ctx, run, lookups) {
		p.reconnects.succeeded.Add(1)
		p.loadShards(ctx) // the cluster may have moved while the shard was down
		log.LogAttrs(ctx, slog.LevelInfo, "segment store: the connection is open again",
			slog.Duration("took", clock.Since(started)))

		return
	}

	p.reconnects.failed.Add(1)
	log.LogAttrs(ctx, slog.LevelInfo, "segment store: the connection could not be opened again",
		slog.Duration("took", clock.Since(started)))
}

// reconnectLoop sends the call until the store answers it or the connect timeout ends, and reports whether it answered.
func (p *Provider) reconnectLoop(ctx context.Context, run *revival, lookups []segment.Lookup) bool {
	reconnectCtx, cancel := context.WithTimeout(ctx, p.revive.bound)
	defer cancel()

	go func() {
		select {
		case <-p.revive.stop:
			cancel()
		case <-reconnectCtx.Done():
		}
	}()

	steps := p.plan(lookups, &Observation{})
	if len(steps) == 0 {
		return false
	}

	joinedRetries := 0

	for {
		if p.closed.Load() {
			return false
		}

		cmds := p.commands(lookups, steps)

		inTx := p.tx.Load()

		replies, _, _ := p.doWithProgress(
			reconnectCtx,
			cmds,
			p.loneFor(steps, inTx),
			inTx,
			func(idx []int, reps []reply) { p.narrowGroup(run, cmds, idx, reps) },
		)
		if anyClosing(replies) {
			return false
		}

		if !connectionFailed(replies) {
			return true
		}

		p.narrowReconnect(run, cmds, replies)

		if joinedRetries < maxJoinedDialRetries && joinedExpiredDial(reconnectCtx, replies) {
			joinedRetries++

			continue
		}

		// the store refused (or immediate retries were exhausted): try again after the gap, until the connect timeout
		// ends the reconnect
		if poller.Wait(reconnectCtx, reviveGap, nil) != nil {
			return false
		}
	}
}

// joinedExpiredDial reports whether reconnectCtx is still live yet every failed reply ended with a context error,
// which happens when valkey-go's mux joined a dying dial started by an earlier lookup whose shorter deadline expired.
func joinedExpiredDial(reconnectCtx context.Context, replies []reply) bool {
	if reconnectCtx.Err() != nil {
		return false
	}

	sawErr := false

	for _, rep := range replies {
		if rep.err == nil {
			continue
		}

		if !errors.Is(rep.err, context.Canceled) && !errors.Is(rep.err, context.DeadlineExceeded) {
			return false
		}

		sawErr = true
	}

	return sawErr
}

// anyClosing reports whether any reply failed because the underlying client is closing or closed.
func anyClosing(replies []reply) bool {
	for _, rep := range replies {
		if errors.Is(rep.err, valkey.ErrClosing) {
			return true
		}
	}

	return false
}

// Snapshot returns the counts.
func (s *ReconnectStats) Snapshot() segment.Reconnects {
	return segment.Reconnects{Started: s.started.Load(), Succeeded: s.succeeded.Load(), Failed: s.failed.Load()}
}
