package segmentstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// The states of a segment store, as the log tells them: nothing yet, working, failing.
const (
	stateNone int32 = iota
	stateWorking
	stateFailing
)

// maxNamedSegments bounds the segment names in the line of a check.
const maxNamedSegments = 5

// storeCheck is what the relay tells about one connection: the outcome of its first connect and probe (the dial, and
// the PING and the permission probes of the provider's Init, which the relay runs anyway), and the state changes of its
// lookups and snapshot pulls. It never adds a command to the store.
type storeCheck struct {
	failedAt clock.Mark
	err      error
	// probeErr is the last retryable failure of the Init of the provider, nil after a pass.
	probeErr error
	done     chan struct{}
	segments map[string]struct{}
	dialErr  error
	failed   atomic.Int64
	dials    atomic.Int32
	state    atomic.Int32
	mu       sync.Mutex
	// checking is true from the moment the start check of the connection is built until it wrote its line: the check
	// is still retrying the failure, so the state lines stay quiet.
	checking atomic.Bool
	// final is true once the outcome cannot change: a pass, or a failure that waiting does not cure. A retryable
	// failure is not final: the next Init of the store replaces it.
	final bool
	// signalled is true while done is closed and the outcome has not been taken by a check yet.
	signalled bool
}

// resolve records the outcome of the check: a pass or a failure that waiting does not cure is final and the first one
// wins. Use [storeCheck.retryable] for a failure that a later attempt may replace.
func (k *storeCheck) resolve(err error) {
	k.record(err, true)
}

// retryable records the failure of an attempt that the next attempt may replace: the check takes it once, then waits
// for the outcome of a new attempt.
func (k *storeCheck) retryable(err error) {
	k.record(err, false)
}

func (k *storeCheck) record(err error, final bool) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.final {
		return
	}

	k.err = err
	k.final = final

	if final {
		k.probeErr = nil
	} else {
		k.probeErr = err
	}

	if !k.signalled {
		k.signalled = true

		close(k.done)
	}
}

// outcome is the recorded outcome and whether there is one.
func (k *storeCheck) outcome() (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	return k.signalled, k.err
}

// wait is the channel that a check waits on: closed when there is an outcome to take.
func (k *storeCheck) wait() <-chan struct{} {
	k.mu.Lock()
	defer k.mu.Unlock()

	return k.done
}

// take returns the outcome and, when it is not final, arms the channel again so that the next check waits for a
// new attempt.
func (k *storeCheck) take() error {
	k.mu.Lock()
	defer k.mu.Unlock()

	if !k.final && k.signalled {
		k.signalled = false
		k.done = make(chan struct{})
	}

	return k.err
}

// lastProbe is the last retryable failure of the Init of the provider, nil when it passed or never failed.
func (k *storeCheck) lastProbe() error {
	k.mu.Lock()
	defer k.mu.Unlock()

	return k.probeErr
}

func (k *storeCheck) noteBound(defs []segmentruntime.BoundDefinition) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.segments == nil {
		k.segments = map[string]struct{}{}
	}

	for i := range defs {
		k.segments[defs[i].Name] = struct{}{}
	}
}

// hasBound is true when a segment is bound to the connection.
func (k *storeCheck) hasBound() bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	return len(k.segments) > 0
}

// bound is the names (at most [maxNamedSegments], sorted) and the number of the segments bound to the connection.
func (k *storeCheck) bound() (string, int) {
	k.mu.Lock()
	defer k.mu.Unlock()

	names := slices.Sorted(maps.Keys(k.segments))

	total := len(names)
	if total > maxNamedSegments {
		names = append(names[:maxNamedSegments], "...")
	}

	return strings.Join(names, ","), total
}

// CheckTargets returns the startup checks of the connections that serve segments from a Valkey or Redis store, for
// [connectcheck.Run]: each waits for what the relay does with the connection anyway (the first dial, then the Init of
// the provider: PING and the permission probes) and reports its result. A connection that no segment uses is skipped.
func (c *Connections) CheckTargets() []connectcheck.Target {
	var out []connectcheck.Target

	for _, name := range c.names() {
		conn := c.conns[name]
		if conn.kind != bootstrap.TypeValkey && conn.kind != bootstrap.TypeRedis {
			continue
		}

		out = append(out, connectcheck.Target{
			Name: name, Kind: conn.kind, Endpoint: conn.endpoint, Bound: conn.dialBound + connectcheck.DefaultBound,
			Attrs:    []slog.Attr{slog.String("use", "segments"), slog.String("checked", "connect,login,commands")},
			Started:  func() { conn.check.checking.Store(true) },
			Last:     conn.check.lastDial,
			Settled:  conn.settled,
			Attempts: conn.attempts,
			After: func() []slog.Attr {
				names, total := conn.check.bound()

				return []slog.Attr{slog.String("segments", names), slog.Int("segmentsBound", total)}
			},
			Check:  conn.runCheck,
			Unused: func() bool { return !conn.needed.Load() },
		})
	}

	return out
}

// runCheck is one try of the start check: the outcome of the first dial and of the Init of the provider, taken when
// there is one, else what the connection shows when the bound of the try ends.
func (c *connection) runCheck(ctx context.Context) error {
	outcome := c.check.wait()

	select {
	case <-outcome:
		return c.check.take()
	case <-c.owner.known:
		if !c.needed.Load() {
			return connectcheck.ErrNotUsed
		}
	case <-ctx.Done():
		return c.atBound(ctx)
	}

	select {
	case <-outcome:
		return c.check.take()
	case <-ctx.Done():
		return c.atBound(ctx)
	}
}

// atBound is what the connection shows when the bound of a try ends before the outcome of its check.
func (c *connection) atBound(ctx context.Context) error {
	if !c.needed.Load() {
		return connectcheck.ErrNotUsed
	}

	probe := c.check.lastProbe()
	if probe != nil {
		return probe // the Init failed and no later attempt passed before the bound ended
	}

	if c.handle.Load() != nil {
		return nil // connected, and no provider has an Init to run (snapshots only)
	}

	last := c.check.lastDial()
	if last != nil {
		return last // the bound ended while the dials kept failing: the class of the last one
	}

	return fmt.Errorf("segment store check: %w", ctx.Err())
}

// dialFailed tells the check that a dial failed: the class is the one the dialer tagged (refused, dns, tls, auth,
// timeout). A store that is not routeable yet (refused, dns, timeout) is dialled again until the bound of the check
// ends; any other class ends the check at once. A startup: wait connection is dialled again for every class but auth,
// tls and permission.
func (c *connection) dialFailed(err error) {
	failed := failure(err)

	// the most specific evidence wins: a plain failure (the sentinel of a client that was closed between two tries)
	// after a network error keeps that error as the class, and the check goes on until its bound
	if connectcheck.ClassOf(failed) == connectcheck.ClassOther && c.check.lastDial() != nil {
		return
	}

	cures := connectcheck.WaitCures
	if c.gated {
		cures = connectcheck.WaitCuresGated // startup: wait keeps dialling through every failure but those
	}

	if !cures(connectcheck.ClassOf(failed)) {
		c.check.resolve(failed)

		return
	}

	c.check.mu.Lock()
	c.check.dialErr = failed
	c.check.mu.Unlock()
}

// lastDial is the failure of the last dial that failed, nil when none did.
func (k *storeCheck) lastDial() error {
	k.mu.Lock()
	defer k.mu.Unlock()

	return k.dialErr
}

// probed tells the check the result of the Init of the provider.
func (c *connection) probed(err error) {
	if errors.Is(err, ErrNotConnected) {
		return
	}

	if err == nil {
		c.check.resolve(nil)

		return
	}

	if c.initClass != nil && !errors.Is(err, dialkit.ErrCredentials) {
		c.probeFailed(connectcheck.Fail(c.initClass(err)))

		return
	}

	c.probeFailed(failure(err))
}

// probeFailed records the failure of the Init of the provider. A startup: wait connection is probed again by the
// next poll for every class but auth, tls and permission, so a failure that waiting cures is not final: a later pass
// replaces it. Any other connection keeps its first outcome.
func (c *connection) probeFailed(err error) {
	if !c.gated || !connectcheck.WaitCuresGated(connectcheck.ClassOf(err)) {
		c.check.resolve(err)

		return
	}

	c.check.retryable(err)
}

func failure(err error) error {
	if errors.Is(err, dialkit.ErrCredentials) {
		return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
	}

	return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOf(err), err))
}

// observe tells the state changes of the connection from the result of a call (a lookup, a snapshot pull): the first
// success, the first failure after a success or a start, and the recovery. A call that did not fail because of the
// store (its caller left) changes nothing. The success path of a working store is one atomic load.
func (c *connection) observe(ctx context.Context, err error) {
	if err == nil {
		if c.check.state.Load() == stateWorking {
			return
		}

		c.succeeded(ctx)

		return
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, ErrNotConnected) {
		return
	}

	c.failedCall(ctx, err)
}

func (c *connection) succeeded(ctx context.Context) {
	check := &c.check

	// the transition and the time of the outage it ends are read together, so that the recovery tells the outage that
	// just ended
	check.mu.Lock()
	previous := check.state.Swap(stateWorking)
	since := check.failedAt
	check.mu.Unlock()

	if previous == stateWorking {
		return
	}

	log := c.owner.log

	if previous == stateNone {
		log.LogAttrs(ctx, slog.LevelInfo, "a segment store answered its first lookup",
			slog.String("connection", c.name), slog.String("kind", c.kind), slog.String("endpoint", c.endpoint))

		return
	}

	log.LogAttrs(
		ctx,
		slog.LevelInfo,
		"a segment store recovered",
		slog.String("connection", c.name),
		slog.String("kind", c.kind),
		slog.String("endpoint", c.endpoint),
		slog.Int64(
			"failed",
			check.failed.Swap(0),
		),
		slog.Duration("duration", clock.Since(since).Round(time.Millisecond)),
	)
}

func (c *connection) failedCall(ctx context.Context, err error) {
	check := &c.check

	// one lock with settled: a failure counted here is never left to a later outage
	check.mu.Lock()
	check.failed.Add(1)

	if check.checking.Load() {
		check.mu.Unlock()

		return // the start check still retries this failure and tells it once
	}

	check.mu.Unlock()

	if check.state.Load() == stateFailing {
		return
	}

	check.mu.Lock()

	if check.state.Swap(stateFailing) == stateFailing {
		check.mu.Unlock()

		return
	}

	check.failedAt = clock.Start()
	check.mu.Unlock()

	class := connectcheck.ClassOf(err)
	if errors.Is(err, dialkit.ErrCredentials) {
		class = connectcheck.ClassAuth
	}

	c.owner.log.LogAttrs(ctx, slog.LevelWarn,
		"a segment store is failing: its segments answer STORE_ERROR and each flag follows the onError of its segment",
		slog.String("connection", c.name), slog.String("kind", c.kind), slog.String("endpoint", c.endpoint),
		slog.String("error", string(class)), slog.String("cause", connectcheck.Cause(class)))
}

// Settling tells whether the start check of the connection still retries it.
func (c *Connections) Settling(name string) bool {
	conn := c.conns[name]

	return conn != nil && conn.check.checking.Load()
}

// settled runs when the start check wrote its line: the failures of the start are told by that line, not by a later
// outage, and the state lines speak again.
func (c *connection) settled() {
	c.check.mu.Lock()
	defer c.check.mu.Unlock()

	c.check.failed.Store(0)
	c.check.checking.Store(false)
}

// attempts is the number of dials the start check saw, whatever their outcome.
func (c *connection) attempts() int { return int(c.check.dials.Load()) }
