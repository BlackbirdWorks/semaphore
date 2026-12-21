package eventaccel_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
)

const panicText = "the queue failed with a secret value"

var errDelete = errors.New("the queue refused the delete")

// action is one answer of a [scriptQueue]: a panic, or messages.
type action struct {
	messages []string
	panics   bool
}

// scriptQueue answers its actions in order, then blocks on live (or until the context ends). It records the time of
// each receive, relative to the start of the test.
type scriptQueue struct {
	live     chan []string
	start    time.Time
	script   []action
	receives []time.Duration
	deleted  int
	mu       sync.Mutex
	// failDeletes makes every delete fail.
	failDeletes bool
}

// sourceModel is a change source as the accelerator sees it: Nudge reads the current version of the store, the way
// the polling source reads the object, and serves it. It carries no version of the event.
type sourceModel struct {
	current atomic.Value
	served  []string
	panics  atomic.Int64
	mu      sync.Mutex
}

// panicQueue panics at each of its first limit receives, then waits for the end of the
// context; it counts the receives that are in flight, so that a receiver that outlived a restart shows.
type panicQueue struct {
	limit  int64
	calls  atomic.Int64
	active atomic.Int64
	most   atomic.Int64
}

func newScriptQueue(script []action) *scriptQueue {
	//idioms:allow wallclock: scriptQueue tracks real elapsed time between events
	return &scriptQueue{script: script, live: make(chan []string), start: time.Now()}
}

func (q *scriptQueue) Receive(ctx context.Context) ([]eventaccel.Message, error) {
	q.mu.Lock()
	q.receives = append(q.receives, time.Since(q.start))

	var (
		current  action
		scripted bool
	)

	if len(q.receives) <= len(q.script) {
		current, scripted = q.script[len(q.receives)-1], true
	}

	q.mu.Unlock()

	var bodies []string

	switch {
	case scripted && current.panics:
		panic(panicText)
	case scripted:
		bodies = current.messages
	default:
		select {
		case bodies = <-q.live:
		case <-ctx.Done():
			return nil, fmt.Errorf("receive: %w", ctx.Err())
		}
	}

	out := make([]eventaccel.Message, 0, len(bodies))
	for _, body := range bodies {
		out = append(out, eventaccel.Message{Body: body, Handle: "h"})
	}

	return out, nil
}

func (q *scriptQueue) Delete(_ context.Context, messages []eventaccel.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.failDeletes {
		return errDelete
	}

	q.deleted += len(messages)

	return nil
}

func (q *scriptQueue) receiveTimes() []time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()

	return append([]time.Duration(nil), q.receives...)
}

func (s *sourceModel) Nudge() bool {
	if s.panics.Add(-1) >= 0 {
		panic(panicText)
	}

	s.poll()

	return true
}

// poll is a poll of the source: it serves what the store holds now.
func (s *sourceModel) poll() {
	//nolint:errcheck // optional type assertion; zero value fails assertion
	version, _ := s.current.Load().(string)

	s.mu.Lock()
	defer s.mu.Unlock()

	s.served = append(s.served, version)
}

func (s *sourceModel) servedVersions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.served...)
}

func newRestartAccelerator(
	t *testing.T,
	queue eventaccel.Queue,
	poller eventaccel.Poller,
	logs *lockedBuffer,
) *eventaccel.Accelerator {
	t.Helper()

	acc, err := eventaccel.New(&eventaccel.Config{
		Queue:       queue,
		Poller:      poller,
		Logger:      slog.New(slog.NewJSONHandler(logs, nil)),
		Watches:     []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
		MinInterval: eventaccel.MinMinInterval,
		// the lowest wait of the spread: half of the delay, so that the schedule is exact
		Jitter: func() float64 { return 0 },
	})
	require.NoError(t, err)

	return acc
}

func event() string { return s3Event("ObjectCreated:Put", key, etagABC) }

// TestAccelerator_RestartsAfterAPanic: a panic in a loop is logged once with its type and stack, never its value, and
// the accelerator starts again after a pause that grows, is bounded, and is short again after progress.
func TestAccelerator_RestartsAfterAPanic(t *testing.T) {
	t.Parallel()

	panics := func(n int) []action {
		out := make([]action, n)
		for i := range out {
			out[i] = action{panics: true}
		}

		return out
	}

	milli := time.Millisecond

	tests := []struct {
		name         string
		script       []action
		wantReceives []time.Duration
		wantRestarts uint64
	}{
		{
			name:         "one panic: running again after the first pause",
			script:       panics(1),
			wantReceives: []time.Duration{0, 500 * milli},
			wantRestarts: 1,
		},
		{
			name:   "a panic at every receive: the pause doubles up to the bound and stays there",
			script: panics(9),
			wantReceives: []time.Duration{
				0,
				500 * milli,
				1500 * milli,
				3500 * milli,
				7500 * milli,
				15500 * milli,
				31500 * milli,
				61500 * milli,
				91500 * milli,
				121500 * milli,
			},
			wantRestarts: 9,
		},
		{
			name:   "a batch that was deleted makes the next pause short again",
			script: []action{{panics: true}, {messages: []string{event()}}, {panics: true}, {panics: true}},
			// the batch at 500ms is progress: the panic that follows waits 500ms, not 1s; the one after waits 1s
			wantReceives: []time.Duration{0, 500 * milli, 500 * milli, 1000 * milli, 2000 * milli},
			wantRestarts: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				queue := newScriptQueue(tt.script)

				var logs lockedBuffer

				acc := newRestartAccelerator(t, queue, &sourceModel{}, &logs)

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)

				go func() { done <- acc.Run(ctx) }()

				time.Sleep(tt.wantReceives[len(tt.wantReceives)-1])
				synctest.Wait()

				assert.Equal(t, tt.wantReceives, queue.receiveTimes())
				assert.Equal(t, tt.wantRestarts, acc.Status().Restarts)
				assert.Equal(t, eventaccel.StateStarting, acc.Status().State)
				assert.Equal(t, int(tt.wantRestarts), strings.Count(logs.String(), `"panicType":"string"`),
					"one record for each panic")
				assert.NotContains(t, logs.String(), panicText)

				cancel()
				require.NoError(t, <-done)
				assert.Equal(t, eventaccel.StateStopped, acc.Status().State)
			})
		})
	}
}

// TestAccelerator_StateWhileRestarting: the status says restarting during the pause, and listening once the queue
// answers again, and a later event is turned into a request of a poll.
func TestAccelerator_StateWhileRestarting(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		queue := newScriptQueue([]action{{panics: true}})
		source := &sourceModel{}
		source.current.Store("v1")

		var logs lockedBuffer

		acc := newRestartAccelerator(t, queue, source, &logs)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- acc.Run(ctx) }()

		synctest.Wait()

		assert.Equal(t, eventaccel.StateRestarting, acc.Status().State)
		assert.Equal(t, uint64(1), acc.Status().Restarts)

		time.Sleep(499 * time.Millisecond)
		synctest.Wait()
		assert.Equal(t, eventaccel.StateRestarting, acc.Status().State, "still in the pause")

		time.Sleep(time.Millisecond)
		synctest.Wait()

		// the queue is asked again and answers nothing yet
		queue.live <- nil

		synctest.Wait()

		assert.Equal(t, eventaccel.StateListening, acc.Status().State)

		queue.live <- []string{event()}

		time.Sleep(eventaccel.MinMinInterval)
		synctest.Wait()

		assert.Equal(t, []string{"v1"}, source.servedVersions(), "the event after the restart is applied at once")
		assert.Equal(t, eventaccel.StateListening, acc.Status().State)

		cancel()
		require.NoError(t, <-done)
	})
}

// TestAccelerator_NoEventIsAppliedOld: what arrives while the accelerator is down is found by the next poll, and an
// old notification that comes after the restart never serves an old state: the accelerator carries no version, a
// request of a poll reads what the store holds now.
func TestAccelerator_NoEventIsAppliedOld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantServed  []string
		redelivered bool
	}{
		{name: "the next poll serves the change of the down window", redelivered: false, wantServed: []string{"v2"}},
		{
			name: "the old notification after the restart serves the newest state, not the old one", redelivered: true,
			wantServed: []string{"v2", "v2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				queue := newScriptQueue([]action{{panics: true}})
				source := &sourceModel{}
				source.current.Store("v1")

				var logs lockedBuffer

				acc := newRestartAccelerator(t, queue, source, &logs)

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)

				go func() { done <- acc.Run(ctx) }()

				synctest.Wait()
				require.Equal(t, eventaccel.StateRestarting, acc.Status().State)

				// the store changes while the accelerator is down
				source.current.Store("v2")

				time.Sleep(time.Second)
				synctest.Wait()

				// the poll of the source, on its own schedule
				source.poll()

				if tt.redelivered {
					queue.live <- []string{event()}

					time.Sleep(eventaccel.MinMinInterval)
					synctest.Wait()
				}

				assert.Equal(t, tt.wantServed, source.servedVersions())

				cancel()
				require.NoError(t, <-done)
			})
		})
	}
}

// TestAccelerator_StopsDuringThePause: the end of the context during the pause ends Run at once.
func TestAccelerator_StopsDuringThePause(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		queue := newScriptQueue([]action{{panics: true}})

		var logs lockedBuffer

		acc := newRestartAccelerator(t, queue, &sourceModel{}, &logs)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		begun := time.Now()

		go func() { done <- acc.Run(ctx) }()

		synctest.Wait()
		require.Equal(t, eventaccel.StateRestarting, acc.Status().State)

		cancel()
		require.NoError(t, <-done)

		assert.Equal(t, time.Duration(0), time.Since(begun), "no wait of the pause was served")
		assert.Equal(t, eventaccel.StateStopped, acc.Status().State)
		assert.Len(t, queue.receiveTimes(), 1, "no receive after the stop")
	})
}

// TestAccelerator_PollerPanicOnEveryEvent: a source that panics at every request of a poll makes the accelerator
// restart after each, bounded by the pause, with a record for each panic and nothing left running.
func TestAccelerator_PollerPanicOnEveryEvent(t *testing.T) {
	t.Parallel()

	const events = 6

	synctest.Test(t, func(t *testing.T) {
		queue := newScriptQueue(nil)
		source := &sourceModel{}
		source.panics.Store(events)

		var logs lockedBuffer

		acc := newRestartAccelerator(t, queue, source, &logs)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- acc.Run(ctx) }()

		timer := time.NewTimer(time.Minute)
		defer timer.Stop()

		// one event every 10 seconds, each asked of the source after the window of a second
		for range events {
			synctest.Wait()

			select {
			case queue.live <- []string{event()}:
			case <-timer.C:
				require.FailNow(t, "the accelerator did not read the queue again")
			}

			time.Sleep(10 * time.Second)
		}

		synctest.Wait()

		status := acc.Status()
		assert.Equal(t, uint64(events), status.Restarts)
		assert.Equal(t, events, strings.Count(logs.String(), `"panicType":"string"`))
		assert.Equal(t, uint64(events), status.Messages[eventaccel.ResultMatched])
		assert.NotContains(t, logs.String(), panicText)

		// the source answers again and the next event is served fast
		source.current.Store("v9")

		queue.live <- []string{event()}

		time.Sleep(10 * time.Second)
		synctest.Wait()

		assert.Equal(t, []string{"v9"}, source.servedVersions())

		cancel()
		require.NoError(t, <-done)
	})
}

func (q *panicQueue) Receive(ctx context.Context) ([]eventaccel.Message, error) {
	now := q.active.Add(1)
	defer q.active.Add(-1)

	for {
		peak := q.most.Load()
		if now <= peak || q.most.CompareAndSwap(peak, now) {
			break
		}
	}

	if q.calls.Add(1) <= q.limit {
		panic(panicText)
	}

	<-ctx.Done()

	return nil, fmt.Errorf("receive: %w", ctx.Err())
}

func (*panicQueue) Delete(context.Context, []eventaccel.Message) error { return nil }

// TestAccelerator_OneReceiverAfterManyRestarts: a loop that fails ends the other one with it, so that 20 restarts leave
// one receiver of the queue and no more, and none after Run returned.
func TestAccelerator_OneReceiverAfterManyRestarts(t *testing.T) {
	t.Parallel()

	const restarts = 20

	synctest.Test(t, func(t *testing.T) {
		queue := &panicQueue{limit: restarts}

		var logs lockedBuffer

		acc := newRestartAccelerator(t, queue, &sourceModel{}, &logs)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- acc.Run(ctx) }()

		time.Sleep(time.Hour)
		synctest.Wait()

		assert.Equal(t, uint64(restarts), acc.Status().Restarts)
		assert.Equal(t, int64(1), queue.active.Load(), "one receiver while running")
		assert.Equal(t, int64(1), queue.most.Load(), "never two at once")

		cancel()
		require.NoError(t, <-done)
		assert.Equal(t, int64(0), queue.active.Load(), "none after Run returned")
	})
}

// TestAccelerator_RunWithEndedContext: a context that ended before Run starts reads nothing and returns nil.
func TestAccelerator_RunWithEndedContext(t *testing.T) {
	t.Parallel()

	queue := newScriptQueue(nil)

	var logs lockedBuffer

	acc := newRestartAccelerator(t, queue, &sourceModel{}, &logs)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, acc.Run(ctx))
	assert.Empty(t, queue.receiveTimes())
	assert.Equal(t, eventaccel.StateStopped, acc.Status().State)
}

// TestAccelerator_DeleteFailureSurvivesARestart: a queue whose deletes fail stays degraded when a panic restarts the
// accelerator and the first receive after it brings nothing.
func TestAccelerator_DeleteFailureSurvivesARestart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		queue := newScriptQueue([]action{{messages: []string{event()}}, {panics: true}, {}})
		queue.failDeletes = true

		var logs lockedBuffer

		acc := newRestartAccelerator(t, queue, &sourceModel{}, &logs)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- acc.Run(ctx) }()

		time.Sleep(10 * time.Second)
		synctest.Wait()

		status := acc.Status()
		assert.Equal(t, eventaccel.StateDegraded, status.State)
		assert.Equal(t, uint64(1), status.Restarts)
		assert.Equal(t, uint64(1), status.DeleteErrors)

		cancel()
		require.NoError(t, <-done)
	})
}
