package manifestreader

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ErrNotPolling is returned by [Reader.Refresh] when the reader is not running: it was not started, or it stopped.
var ErrNotPolling = errors.New("manifestreader: the reader is not polling")

// RefreshResult is the outcome of the round a [Reader.Refresh] waited for. It is never serialised: the endpoint of the
// relay answers with a type of its own.
type RefreshResult struct {
	// Poll is the result of the poll of the manifest: a Poll* result and its reason.
	Poll PollStatus
	// Generation is the generation of the held manifest after the round, zero before the first accepted one.
	Generation uint64
	// Changed says that the round accepted a manifest of another generation than the one held before it.
	Changed bool
	// Revision is the number of the last snapshot the reader emitted, zero before the first: the snapshot the round
	// produced, or the one that was already out when it produced none.
	Revision uint64
}

// refreshCall is the waiters of one round: they all get its result.
type refreshCall struct {
	done    chan struct{}
	result  RefreshResult
	waiters int
}

// refresher is the trigger of the polling loop. The zero value is not usable: use [newRefresher].
//
// The state under mu is the truth: pending is the registered callers that no round has begun for. The wake channel is
// only a signal derived from it, written and drained under mu only (by register, begin and complete). Invariants:
//
//   - a registered caller is always served by a round that begins after its registration, or released by stop or its
//     context: registration and its signal are one locked section, and complete reports "callers pending" from the
//     state, so the loop starts the next round at once whoever consumed the signal (a wait that it cuts short does);
//   - no round runs because of a signal without a registered caller: begin drains the signal of the callers it takes,
//     and complete drains the one of the callers it leaves to the next round (the loop starts it without a wait), so a
//     signal exists only while pending is not empty.
type refresher struct {
	// pending is the call that the next round to start serves: a round that already started never serves a call that
	// arrived after it (it read the manifest before the request).
	pending *refreshCall
	// running is the call of the round that runs; it holds the calls that arrived before the round started.
	running *refreshCall
	// wake asks the loop to poll now; it has room for one request, a second one is the same request.
	wake chan struct{}
	// stopped is closed when the loop ended.
	stopped chan struct{}
	mu      sync.Mutex
}

func newRefresher() *refresher {
	return &refresher{wake: make(chan struct{}, 1), stopped: make(chan struct{})}
}

// Refresh makes the reader poll the manifest now, through the loop that polls on schedule: there is no second poll
// path. Calls that arrive while a round is waiting to start share that round and its result. A call that arrives
// while a round runs is served by the next round: the round that runs read the manifest before the call arrived, so
// its result is never the answer. It returns when that round ended or ctx is done; the round itself is not cancelled
// by ctx, it is bounded by the request timeout of the reader.
func (r *Reader) Refresh(ctx context.Context) (RefreshResult, error) {
	trigger := r.refresh

	select {
	case <-trigger.stopped:
		return RefreshResult{}, ErrNotPolling
	default:
	}

	if !r.started.Load() {
		return RefreshResult{}, ErrNotPolling
	}

	trigger.mu.Lock()

	call := trigger.pending
	if call == nil {
		call = &refreshCall{done: make(chan struct{})}
		trigger.pending = call
	}

	call.waiters++

	// the signal is part of the registration: the loop never sees a registered caller without it
	select {
	case trigger.wake <- struct{}{}:
	default:
	}

	trigger.mu.Unlock()

	select {
	case <-call.done:
		return call.result, nil
	case <-trigger.stopped:
		return RefreshResult{}, ErrNotPolling
	case <-ctx.Done():
		return RefreshResult{}, fmt.Errorf("manifestreader: waiting for the refresh: %w", ctx.Err())
	}
}

// Nudge asks for a poll now, like [Reader.Refresh], for a caller that does not wait: the loop that polls on schedule
// runs it (there is no second poll path), and its fetches are spread like the ones of a scheduled poll, so a fleet that
// is nudged at the same moment does not fetch at the same moment. Calls that arrive before the round starts are one
// request. etag is the ETag of the manifest object that the caller was told about, without quotes or with them; it is
// not sent anywhere: when the reader has already read that ETag there is nothing to poll for and Nudge returns false.
// It also returns false when the reader is not polling. It never blocks.
func (r *Reader) Nudge(etag string) bool {
	trigger := r.refresh

	select {
	case <-trigger.stopped:
		return false
	default:
	}

	if !r.started.Load() {
		return false
	}

	if etag != "" {
		if held := r.seenETag.Load(); held != nil && sameETag(*held, etag) {
			return false
		}
	}

	trigger.mu.Lock()

	select {
	case trigger.wake <- struct{}{}:
	default:
	}

	trigger.mu.Unlock()

	return true
}

// setSeen records the ETag that the next poll sends, for the poll loop and for [Reader.Nudge].
func (r *Reader) setSeen(etag string) {
	r.seen = etag
	r.seenETag.Store(&etag)
}

// sameETag compares two ETags by their opaque tag, whatever the quotes or the weak prefix.
func sameETag(a, b string) bool {
	return strings.Trim(strings.TrimPrefix(a, "W/"), `"`) == strings.Trim(strings.TrimPrefix(b, "W/"), `"`)
}

// hasPending reports whether a caller of [Reader.Refresh] waits for the next round.
func (t *refresher) hasPending() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.pending != nil
}

// begin is called when a round starts: the calls that arrived so far are served by this round, the ones that arrive
// from now on wait for the next.
func (t *refresher) begin() {
	t.mu.Lock()
	t.running, t.pending = t.pending, nil

	// the signal of the calls this round serves is spent
	t.drain()
	t.mu.Unlock()
}

// drain empties the wake signal. The caller holds mu.
func (t *refresher) drain() {
	select {
	case <-t.wake:
	default:
	}
}

// complete gives the result of a round to the calls that began it, if any. It reports whether calls wait for the next
// round, from the state and not from the signal (the delay that spreads the fetches may have taken it): the loop then
// starts that round at once, with no wait.
func (t *refresher) complete(result *RefreshResult) bool {
	t.mu.Lock()
	call := t.running
	t.running = nil
	later := t.pending != nil

	if later {
		// the loop does not wait: a signal that is left would only start another round
		t.drain()
	}

	t.mu.Unlock()

	if call != nil {
		call.result = *result

		close(call.done)
	}

	return later
}

// roundResult is what a round left in the status, compared with the generation held before it.
func (r *Reader) roundResult(before uint64) RefreshResult {
	status := r.Status()

	return RefreshResult{
		Poll: status.Poll, Generation: status.Manifest.Generation, Changed: status.Manifest.Generation != before,
		Revision: r.revision,
	}
}

// sleepOrRefresh is sleep that a refresh request cuts short: it reports true when the loop must poll now. The virtual
// time advances only for a wait that completed.
func (r *Reader) sleepOrRefresh(ctx context.Context, delay time.Duration) (bool, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	started := r.now()

	go func() { done <- r.sched.Wait(waitCtx, delay) }()

	select {
	case err := <-done:
		if err != nil {
			return false, fmt.Errorf("manifestreader: %w", err)
		}

		r.vnow += delay

		return false, nil
	case <-r.refresh.wake:
		cancel()

		waitErr := <-done
		_ = waitErr // the wait was cancelled on purpose

		// the time that passed counts: the retries of the failed objects are instants of this virtual clock
		r.vnow += min(max(r.now().Sub(started), 0), delay)

		return true, nil
	}
}
