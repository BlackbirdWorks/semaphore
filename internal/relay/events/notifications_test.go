package events_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

const (
	keyedSet  = "keyed"
	pubOneSet = "pub-one"
)

// errRemoteDown is the cause of a failing notifier.
var errRemoteDown = errors.New("remote down")

// gatedNotifier records the keys of the diffs it gets, after an optional gate.
type gatedNotifier struct {
	gate    chan struct{}
	entered chan struct{}
	got     chan struct{}
	log     *orderLog
	label   string
}

func ndef(name, identity string, n notifier.Notifier) events.NotifierDef {
	return events.NewNotifierDef(name, kindWebhook, identity, n)
}

// startNotifications returns a started worker that reads the returned channel.
func startNotifications(
	tb testing.TB, cfg *events.NotificationsConfig,
) (*events.Notifications, chan flagruntime.Change) {
	tb.Helper()

	changes := make(chan flagruntime.Change)
	notes := newNotifications(tb, cfg)

	require.NoError(tb, notes.Start(context.Background(), changes))
	//nolint:errcheck // best-effort cleanup in test teardown
	cleanupBounded(tb, func() { _ = notes.Shutdown(canceled()) })

	return notes, changes
}

// seqs returns, per flag set, the sequence numbers a notifier received, in the order it received them.
func seqs(tb testing.TB, diffs []notifier.DiffCache, flagSets map[string]string) map[string][]int {
	tb.Helper()

	out := map[string][]int{}

	for _, diff := range diffs {
		for key := range diff.Added {
			seq, err := strconv.Atoi(key)
			require.NoError(tb, err)

			name := flagSets[key]
			out[name] = append(out[name], seq)
		}
	}

	return out
}

func TestNotifications_EveryNotifierGetsEveryChangeInOrder(t *testing.T) {
	t.Parallel()

	const (
		perSet = 40
		sets   = 3
	)

	first, second := &recordingNotifier{got: make(chan notifier.DiffCache, 1000)}, &recordingNotifier{
		got: make(chan notifier.DiffCache, 1000),
	}

	notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: sets * perSet})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("a", "v1", first), ndef("b", "v1", second)})
	require.NoError(t, err)

	owner := map[string]string{} // sequence number -> flag set
	want := map[string][]int{}

	// the sequence numbers are unique, the changes of the flag sets are interleaved
	for i := range perSet {
		for s := range sets {
			name := "set-" + strconv.Itoa(s)
			seq := i*sets + s
			owner[strconv.Itoa(seq)] = name
			want[name] = append(want[name], seq)

			changes <- change(name, seq)
		}
	}

	for range sets * perSet {
		await(t, first.got, "the first notifier")
		await(t, second.got, "the second notifier")
	}

	assert.Equal(t, want, seqs(t, first.received(), owner), "first notifier: each change once, in order per flag set")
	assert.Equal(t, want, seqs(t, second.received(), owner), "second notifier: each change once, in order per flag set")
}

// TestNotifications_BlockedNotifierDelaysOnlyItself gates one notifier: the other gets everything, the channel is
// consumed all the time, and the blocked one drops what its bounded queue cannot hold.
func TestNotifications_BlockedNotifierDelaysOnlyItself(t *testing.T) {
	t.Parallel()

	const (
		queue = 8
		total = 30
	)

	blocked := &recordingNotifier{gate: newGate(t), entered: make(chan struct{}, 1)}
	healthy := &recordingNotifier{got: make(chan notifier.DiffCache, total)}

	notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: queue})

	_, err := notes.Apply(
		context.Background(),
		[]events.NotifierDef{ndef("blocked", "v1", blocked), ndef("healthy", "v1", healthy)},
	)
	require.NoError(t, err)

	changes <- change("set", 0)

	await(t, blocked.entered, "the blocked notifier to take its first change")

	for i := 1; i < total; i++ {
		// the unbuffered channel is read at once: a stalled consumer fails the test by timeout
		changes <- change("set", i)

		await(t, healthy.got, "the healthy notifier")
	}

	await(t, healthy.got, "the healthy notifier, first change")

	status := notes.Status()
	require.Len(t, status.Notifiers, 2)

	byName := map[string]events.NotifierStatus{}
	for _, n := range status.Notifiers {
		byName[n.Name] = n
	}

	assert.Zero(t, byName["healthy"].Dropped)
	assert.Equal(t, uint64(queue), byName["blocked"].Queued)
	assert.Equal(t, uint64(total-1-queue), byName["blocked"].Dropped, "what the bounded queue could not hold")

	// the healthy notifier counts a change after its call returns: its total is read after the shutdown ended it
	close(blocked.gate)
	require.NoError(t, notes.Shutdown(bounded(t)))

	for _, n := range notes.Status().Notifiers {
		if n.Name == "healthy" {
			assert.Equal(t, uint64(total), n.Delivered)
		}
	}
}

func TestNotifications_PanicIsRecoveredLoggedOnceAndCounted(t *testing.T) {
	t.Parallel()

	rec, lines := newLogRecorder()
	panicky := &recordingNotifier{panicOn: "1", got: make(chan notifier.DiffCache, 4)}

	notes, changes := startNotifications(t, &events.NotificationsConfig{Logger: slog.New(rec)})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("p", "v1", panicky)})
	require.NoError(t, err)

	changes <- change("set", 0)

	changes <- change("set", 1) // panics

	changes <- change("set", 2)

	await(t, panicky.got, "change 0")
	await(t, panicky.got, "change 2")

	require.NoError(t, notes.Shutdown(bounded(t)))

	status := notes.Status().Notifiers[0]
	assert.Equal(t, uint64(1), status.Panics)
	assert.Equal(t, uint64(2), status.Delivered, "the changes around the panic were delivered")

	var panics []string

	for _, line := range lines() {
		if strings.Contains(line, panicguard.Message) {
			panics = append(panics, line)
		}
	}

	require.Len(t, panics, 1, "logged once")
	assert.Contains(t, panics[0], "notifier=p")
	assert.Contains(t, panics[0], "panicType=string", "the type of the panic value is logged")
	assert.Contains(t, panics[0], "stack=", "the stack of the panic is logged")
	assert.NotContains(t, panics[0], "boom", "the value of a panic can carry a secret")
}

func TestNotifications_ErrorsAreCountedAndLoggedWithoutTheMessage(t *testing.T) {
	t.Parallel()

	rec, lines := newLogRecorder()
	failing := &recordingNotifier{
		err: fmt.Errorf("post https://hooks.example/CANARY-WEBHOOK-TOKEN: %w", errRemoteDown),
		got: make(chan notifier.DiffCache, 2),
	}

	notes, changes := startNotifications(t, &events.NotificationsConfig{Logger: slog.New(rec)})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("f", "v1", failing)})
	require.NoError(t, err)

	changes <- change("set", 0)

	await(t, failing.got, "the change")
	require.NoError(t, notes.Shutdown(bounded(t)))

	status := notes.Status().Notifiers[0]
	assert.Equal(t, uint64(1), status.Errors)
	assert.Zero(t, status.Delivered)
	assert.Equal(t, events.ErrorOther, status.LastError)

	joined := strings.Join(lines(), "\n")
	assert.Contains(t, joined, "the notifier failed")
	assert.NotContains(t, joined, "CANARY-WEBHOOK-TOKEN", "the message of a notifier error can carry its URL")
}

func TestNotifications_BroadcastHook(t *testing.T) {
	t.Parallel()

	tests := []struct {
		hook       func(got chan<- flagruntime.Change) func(flagruntime.Change)
		name       string
		wantLogged string
		changes    []flagruntime.Change
		wantFlags  []string
	}{
		{
			name:    "every change with a diff, none without",
			changes: []flagruntime.Change{change("a", 1), {FlagSet: "empty"}, change("b", 2)},
			hook: func(got chan<- flagruntime.Change) func(flagruntime.Change) {
				return func(c flagruntime.Change) { got <- c }
			},
			wantFlags: []string{"a", "b"},
		},
		{
			name:    "a panic of the hook is recovered and the next change is delivered",
			changes: []flagruntime.Change{change("boom", 1), change("b", 2)},
			hook: func(got chan<- flagruntime.Change) func(flagruntime.Change) {
				return func(c flagruntime.Change) {
					if c.FlagSet == "boom" {
						panic("marker-of-the-hook-value")
					}

					got <- c
				}
			},
			wantFlags:  []string{"b"},
			wantLogged: panicguard.Message,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec, lines := newLogRecorder()
			got := make(chan flagruntime.Change, 4)
			notes, changes := startNotifications(
				t,
				&events.NotificationsConfig{Logger: slog.New(rec), Broadcast: tt.hook(got)},
			)

			for _, c := range tt.changes {
				changes <- c
			}

			var flagSets []string
			for range tt.wantFlags {
				flagSets = append(flagSets, await(t, got, "the hook").FlagSet)
			}

			require.NoError(t, notes.Shutdown(bounded(t)))
			assert.Equal(t, tt.wantFlags, flagSets)
			assert.Empty(t, got, "no other change reached the hook")

			if tt.wantLogged != "" {
				assert.Contains(t, strings.Join(lines(), "\n"), tt.wantLogged)
			}

			assert.NotContains(t, strings.Join(lines(), "\n"), "marker-of-the-hook-value",
				"the value of a panic is not logged")
		})
	}
}

func TestNotifications_Reload(t *testing.T) {
	t.Parallel()

	keep := &recordingNotifier{got: make(chan notifier.DiffCache, 8)}
	oldB := &recordingNotifier{got: make(chan notifier.DiffCache, 8)}
	newB := &recordingNotifier{got: make(chan notifier.DiffCache, 8)}
	gone := &recordingNotifier{got: make(chan notifier.DiffCache, 8)}

	notes, changes := startNotifications(t, &events.NotificationsConfig{})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{
		ndef("keep", "v1", keep), ndef("b", "v1", oldB), ndef("gone", "v1", gone),
	})
	require.NoError(t, err)

	changes <- change("set", 1)

	for _, n := range []*recordingNotifier{keep, oldB, gone} {
		await(t, n.got, "the first change")
	}

	set, err := notes.Apply(context.Background(), []events.NotifierDef{
		ndef("keep", "v1", &recordingNotifier{}), ndef("b", "v2", newB), ndef("added", "v1", &recordingNotifier{}),
	})
	require.NoError(t, err)
	assert.Equal(
		t,
		events.ReloadSet{
			Kept:     []string{"keep"},
			Replaced: []string{"b"},
			Added:    []string{"added"},
			Removed:  []string{"gone"},
		},
		set,
	)

	changes <- change("set", 2)

	await(t, keep.got, "the second change")
	await(t, newB.got, "the second change")

	assert.Equal(t, []string{"1", "2"}, addedKeys(keep.received()), "the kept notifier is the same one")
	assert.Equal(t, []string{"1"}, addedKeys(oldB.received()), "the replaced notifier got nothing after the reload")
	assert.Equal(t, []string{"1"}, addedKeys(gone.received()), "the removed notifier got nothing after the reload")
	assert.Equal(t, []string{"2"}, addedKeys(newB.received()))

	states := map[string]string{}
	for _, n := range notes.Status().Notifiers {
		states[n.Name+"/"+n.State] = n.Kind
	}

	assert.Contains(t, states, "gone/"+events.StateStopped)
	assert.Contains(t, states, "keep/"+events.StateRunning)
}

func TestNotifications_ReloadDrainPastDeadline(t *testing.T) {
	t.Parallel()

	stuck := &recordingNotifier{gate: newGate(t), entered: make(chan struct{}, 1)}

	notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: 8, DrainTimeout: time.Nanosecond})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("stuck", "v1", stuck)})
	require.NoError(t, err)

	for i := range 4 {
		changes <- change("set", i)
	}

	await(t, stuck.entered, "the notifier to take a change")

	// a change without a diff is skipped: the consumer takes it only after it dispatched the four before it
	changes <- fence()

	set, err := notes.Apply(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, events.ReloadSet{Removed: []string{"stuck"}, Cut: []string{"stuck"}}, set)

	cut := notes.Status().Notifiers[0]
	assert.Equal(t, events.StateCut, cut.State)

	// the call that hung ends: the instance is stopped, whoever waited for it
	close(stuck.gate)
	require.NoError(t, notes.WaitDrains(bounded(t)))

	finished := notes.Status().Notifiers[0]
	assert.Equal(t, events.StateStopped, finished.State)
	assert.Equal(t, uint64(1), finished.Delivered, "the call in progress was delivered")
	assert.Equal(t, uint64(3), finished.Dropped, "the changes queued behind it were dropped and counted")
}

func TestNotifications_Lifecycle(t *testing.T) {
	t.Parallel()

	changes := make(chan flagruntime.Change)
	notes := newNotifications(t, &events.NotificationsConfig{})

	rec := &recordingNotifier{got: make(chan notifier.DiffCache, 4)}

	// the goroutines are started under the label: the consumer by Start, the one of the notifier by Apply
	label := labeledRun(t, func(ctx context.Context) {
		require.NoError(t, notes.Start(ctx, changes))

		_, err := notes.Apply(ctx, []events.NotifierDef{ndef("a", "v1", rec)})
		require.NoError(t, err)
	})

	require.ErrorIs(t, notes.Start(context.Background(), changes), events.ErrAlreadyStarted)

	changes <- change("set", 1)

	await(t, rec.got, "the change")
	assert.Equal(t, 2, labelled(label), "the consumer and the goroutine of the notifier")

	require.NoError(t, notes.Shutdown(bounded(t)))
	require.NoError(t, notes.Shutdown(bounded(t)), "the second call does nothing")
	<-notes.Done()
	assertNoLabelled(t, label, "no goroutine is left")

	require.ErrorIs(t, notes.Start(context.Background(), changes), events.ErrClosed)

	_, err := notes.Apply(context.Background(), nil)
	require.ErrorIs(t, err, events.ErrClosed)
}

func TestNotifications_ClosedChannelAndContextStopTheConsumer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// stop ends the consumer, one way or the other
		stop func(changes chan flagruntime.Change, cancel context.CancelFunc)
		name string
	}{
		{
			name: "the channel is closed",
			stop: func(changes chan flagruntime.Change, _ context.CancelFunc) { close(changes) },
		},
		{name: "the context is done", stop: func(_ chan flagruntime.Change, cancel context.CancelFunc) { cancel() }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var cancel context.CancelFunc

			notes := newNotifications(t, &events.NotificationsConfig{})
			changes := make(chan flagruntime.Change)

			label := labeledRun(t, func(ctx context.Context) {
				ctx, cancel = context.WithCancel(ctx)
				require.NoError(t, notes.Start(ctx, changes))
			})

			tt.stop(changes, cancel)

			require.NoError(t, notes.Shutdown(bounded(t)))
			assertNoLabelled(t, label, "the consumer goroutine exits")
		})
	}
}

func TestNotifications_ShutdownDeliversWhatIsQueued(t *testing.T) {
	t.Parallel()

	rec := &recordingNotifier{gate: newGate(t), entered: make(chan struct{}, 1)}
	notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: 16})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("a", "v1", rec)})
	require.NoError(t, err)

	for i := range 5 {
		changes <- change("set", i)
	}

	await(t, rec.entered, "the notifier to take a change")

	done := make(chan error, 1)
	shutdownCtx := bounded(t) // registered here, on the test goroutine

	go func() { done <- notes.Shutdown(shutdownCtx) }()

	close(rec.gate)
	require.NoError(t, await(t, done, "the shutdown"))

	assert.Equal(t, []string{"0", "1", "2", "3", "4"}, addedKeys(rec.received()), "the queued changes were delivered")
	assert.Equal(t, events.StateStopped, notes.Status().Notifiers[0].State)
}

// TestNotifications_CountersSurviveReloads checks that the totals of a notifier name carry across the instances.
// A notifier counts a change after its call returns, so a receiver can hold a change a moment before the counter
// has it. The signal that a delivery ended is the end of the drain: Apply returns after the instance it replaces or
// removes delivered what it held.
func TestNotifications_CountersSurviveReloads(t *testing.T) {
	t.Parallel()

	notes, changes := startNotifications(t, &events.NotificationsConfig{})

	for gen := range 3 {
		rec := &recordingNotifier{got: make(chan notifier.DiffCache, 4)}
		set, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "gen-"+strconv.Itoa(gen), rec)})
		require.NoError(t, err)
		assert.Empty(t, set.Cut)

		// the previous instance ended its drain inside Apply: its change is counted
		assert.Equal(t, uint64(gen), delivered(t, notes), "cumulative over the instances")

		changes <- change("set", gen)

		await(t, rec.got, "the change")
	}

	set, err := notes.Apply(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, set.Cut)
	assert.Equal(t, uint64(3), delivered(t, notes), "the last instance ended its drain")
}

// fence is a change without a diff: the consumer skips it, and takes it only after it dispatched the changes before.
func fence() flagruntime.Change { return flagruntime.Change{FlagSet: "fence"} }

// delivered returns the delivered counter of the only notifier name.
func delivered(tb testing.TB, notes *events.Notifications) uint64 {
	tb.Helper()

	status := notes.Status().Notifiers
	require.Len(tb, status, 1, "one entry per name")

	return status[0].Delivered
}

// assertAccounted checks one snapshot: every change handed in is in exactly one bucket.
func assertAccounted(tb testing.TB, got *events.NotifierStatus) {
	tb.Helper()

	assert.Equal(tb,
		got.Handed,
		got.Delivered+got.Errors+got.Panics+got.Dropped+got.Queued+got.InFlight,
		"every change handed in is in one bucket")
}

// TestNotifications_CountersAcrossReloads reloads while a delivery is in flight and checks that every change is
// counted once, as delivered, failed, panicked or dropped, whatever the instance that handled it, and that the status
// shows what the instance that still drains holds.
func TestNotifications_CountersAcrossReloads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err           error
		name          string
		panicOn       string
		queue         int
		sent          int
		reloads       int
		wantQueued    uint64
		wantDelivered uint64
		wantErrors    uint64
		wantPanics    uint64
		wantDropped   uint64
	}{
		{name: "one in flight", queue: 8, sent: 1, reloads: 1, wantDelivered: 1},
		{name: "queued behind the one in flight", queue: 8, sent: 4, reloads: 1, wantQueued: 3, wantDelivered: 4},
		{name: "two reloads in a row", queue: 8, sent: 3, reloads: 2, wantQueued: 2, wantDelivered: 3},
		{name: "failing notifier", err: errRemoteDown, queue: 8, sent: 3, reloads: 2, wantQueued: 2, wantErrors: 3},
		{
			name: "panicking notifier", panicOn: "1", queue: 8, sent: 3, reloads: 1,
			wantQueued: 2, wantDelivered: 2, wantPanics: 1,
		},
		{
			name: "dropped by the bounded queue", queue: 2, sent: 5, reloads: 1,
			wantQueued: 2, wantDelivered: 3, wantDropped: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			old := &recordingNotifier{
				err: tt.err, panicOn: tt.panicOn, gate: newGate(t), entered: make(chan struct{}, 1),
			}
			notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: tt.queue})

			_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v0", old)})
			require.NoError(t, err)

			changes <- change("set", 0)

			await(t, old.entered, "the notifier to take a change")

			for i := 1; i < tt.sent; i++ {
				changes <- change("set", i)
			}

			changes <- fence()

			// the reload starts while the first call is in flight: the call is held until the swap is published
			applied := make(chan error, 1)

			go func() {
				_, applyErr := notes.Apply(context.Background(), []events.NotifierDef{
					ndef("n", "v1", &recordingNotifier{err: tt.err, panicOn: tt.panicOn}),
				})
				applied <- applyErr
			}()

			swapPublished(t, notes)

			held := notes.Status().Notifiers[0]
			assertAccounted(t, &held)
			assert.Equal(t, uint64(max(tt.sent, 0)), held.Handed)
			assert.Equal(t, uint64(1), held.InFlight, "the held call is still in flight after the swap")
			assert.Equal(t, tt.wantQueued, held.Queued, "the status shows what the draining instance still queues")
			assert.Equal(t, tt.wantDropped, held.Dropped)
			assert.Zero(t, held.Delivered+held.Errors+held.Panics)

			close(old.gate)
			require.NoError(t, await(t, applied, "the reload"))

			for i := 2; i <= tt.reloads; i++ {
				_, err = notes.Apply(context.Background(), []events.NotifierDef{
					ndef("n", "v"+strconv.Itoa(i), &recordingNotifier{err: tt.err, panicOn: tt.panicOn}),
				})
				require.NoError(t, err)
			}

			status := notes.Status().Notifiers
			require.Len(t, status, 1)
			assertAccounted(t, &status[0])
			assert.Equal(t, tt.wantDelivered, status[0].Delivered)
			assert.Equal(t, tt.wantErrors, status[0].Errors)
			assert.Equal(t, tt.wantPanics, status[0].Panics)
			assert.Equal(t, tt.wantDropped, status[0].Dropped)
			assert.Equal(t, uint64(max(tt.sent, 0)), status[0].Handed)
			assert.Zero(t, status[0].Queued+status[0].InFlight, "everything ended")
		})
	}
}

// TestNotifications_HardStopCountsTheQueue cuts a drain while a call is held: the changes still queued are dropped and
// counted at once, and the call in progress stays in flight until it returns.
func TestNotifications_HardStopCountsTheQueue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		sent        int
		wantDropped uint64
	}{
		{name: "changes queued behind the call", sent: 4, wantDropped: 3},
		{name: "nothing queued", sent: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			held := &recordingNotifier{gate: newGate(t), entered: make(chan struct{}, 1)}
			notes, changes := startNotifications(t, &events.NotificationsConfig{
				QueueSize: 8,
				DrainContext: func(context.Context) (context.Context, context.CancelFunc) {
					return canceled(), func() {}
				},
			})

			_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v0", held)})
			require.NoError(t, err)

			changes <- change("set", 0)

			await(t, held.entered, "the notifier to take a change")

			for i := 1; i < tt.sent; i++ {
				changes <- change("set", i)
			}

			changes <- fence()

			set, err := notes.Apply(context.Background(), nil)
			require.NoError(t, err)
			assert.Equal(t, []string{"n"}, set.Cut)

			cut := notes.Status().Notifiers[0]
			assertAccounted(t, &cut)
			assert.Equal(t, events.StateCut, cut.State)
			assert.Equal(t, tt.wantDropped, cut.Dropped, "the queue was counted at the hard stop")
			assert.Equal(t, uint64(1), cut.InFlight, "the call in progress is still in flight")
			assert.Zero(t, cut.Queued)

			close(held.gate)
			require.NoError(t, notes.WaitDrains(bounded(t)))

			done := notes.Status().Notifiers[0]
			assertAccounted(t, &done)
			assert.Equal(t, uint64(1), done.Delivered)
			assert.Equal(t, tt.wantDropped, done.Dropped)
			assert.Zero(t, done.InFlight)
		})
	}
}

// TestNotifications_CountersNeverGoDown reads the counters while changes flow and the notifier is replaced.
func TestNotifications_CountersNeverGoDown(t *testing.T) {
	t.Parallel()

	const (
		total   = 200
		reloads = 20
	)

	notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: total / 4})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v0", &recordingNotifier{})})
	require.NoError(t, err)

	sent := make(chan struct{})
	reloaded := make(chan error, 1)

	go func() {
		for i := range total {
			changes <- change("set", i)
		}

		changes <- fence()

		close(sent)
	}()

	go func() {
		var applyErr error

		for i := 1; i <= reloads && applyErr == nil; i++ {
			_, applyErr = notes.Apply(context.Background(), []events.NotifierDef{
				ndef("n", "v"+strconv.Itoa(i), &recordingNotifier{panicOn: strconv.Itoa(i)}),
			})
		}

		reloaded <- applyErr
	}()

	var last events.NotifierStatus

	for done := false; !done; {
		select {
		case <-sent:
			done = true
		default:
		}

		for _, got := range notes.Status().Notifiers {
			assertAccounted(t, &got)
			assert.GreaterOrEqual(t, got.Delivered, last.Delivered, "delivered went down")
			assert.GreaterOrEqual(t, got.Errors, last.Errors, "errors went down")
			assert.GreaterOrEqual(t, got.Panics, last.Panics, "panics went down")
			assert.GreaterOrEqual(t, got.Dropped, last.Dropped, "dropped went down")
			assert.GreaterOrEqual(t, got.Handed, last.Handed, "handed went down")

			last = got
		}
	}

	require.NoError(t, await(t, reloaded, "the reloads"))

	set, err := notes.Apply(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, set.Cut)

	final := notes.Status().Notifiers[0]
	assertAccounted(t, &final)
	assert.Equal(t, uint64(total), final.Handed)
	assert.Zero(t, final.Queued+final.InFlight)
}

// TestNotifications_ReloadFromSpecs builds the notifiers from the specs.
func TestNotifications_ReloadFromSpecs(t *testing.T) {
	t.Parallel()

	cfg, opts := parse(t, "notifiers:\n  n: {kind: slack, webhookUrl: {fromEnv: URL}}\n")
	notes := newNotifications(t, &events.NotificationsConfig{Builder: events.Builder{Secrets: opts}})

	require.NoError(t, notes.Start(context.Background(), nil), "a nil channel is allowed")
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = notes.Shutdown(canceled()) })

	set, err := notes.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.Equal(t, events.ReloadSet{Added: []string{"n"}}, set)

	set, err = notes.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.Equal(t, events.ReloadSet{Kept: []string{"n"}}, set)

	_, err = notes.Reload(
		context.Background(),
		events.Specs{Notifiers: map[string]bootstrap.Notifier{"n": {Kind: kindNope}}},
	)
	require.ErrorIs(t, err, events.ErrUnknownKind)
}

// TestNotifications_ContextEndShutsDown checks that the end of the context of Start shuts the notifications down.
func TestNotifications_ContextEndShutsDown(t *testing.T) {
	t.Parallel()

	rec := &recordingNotifier{got: make(chan notifier.DiffCache, 4)}
	notes := newNotifications(t, &events.NotificationsConfig{})
	changes := make(chan flagruntime.Change)
	ctx, cancel := context.WithCancel(context.Background())

	require.NoError(t, notes.Start(ctx, changes))

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v1", rec)})
	require.NoError(t, err)

	changes <- change("set", 1)

	await(t, rec.got, "the change")
	cancel()
	await(t, notes.Done(), "the shutdown that the end of the context starts")

	_, err = notes.Apply(context.Background(), nil)
	require.ErrorIs(t, err, events.ErrClosed)
}

// TestNotifications_WaitDrains checks that WaitDrains waits for the instances that left the set, and only for them:
// the instances that serve the configuration are not draining and are never waited for.
func TestNotifications_WaitDrains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		old     *recordingNotifier
		ctx     func() context.Context
		after   func(old, keep events.NotifierDef) []events.NotifierDef
		wantErr error
		name    string
		// stuckUntilReleased holds the old notifier in its first change until the test ends or releases it
		stuckUntilReleased bool
	}{
		{
			name: "a retired instance that finishes", old: &recordingNotifier{},
			ctx: context.Background,
			after: func(_, keep events.NotifierDef) []events.NotifierDef {
				return []events.NotifierDef{keep}
			},
			wantErr: nil,
		},
		{
			name: "no retired instance, only active ones", old: &recordingNotifier{},
			ctx: context.Background,
			after: func(old, keep events.NotifierDef) []events.NotifierDef {
				return []events.NotifierDef{old, keep}
			},
			wantErr: nil,
		},
		{
			name:               "the context ends before a stuck retired instance",
			old:                &recordingNotifier{},
			stuckUntilReleased: true,
			ctx:                canceled,
			after: func(_, keep events.NotifierDef) []events.NotifierDef {
				return []events.NotifierDef{keep}
			},
			wantErr: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			notes, changes := startNotifications(t, &events.NotificationsConfig{DrainTimeout: time.Nanosecond})

			if tt.stuckUntilReleased {
				tt.old.gate = newGate(t)
			}

			oldDef, keepDef := ndef("old", "v1", tt.old), ndef("keep", "v1", &recordingNotifier{})

			_, err := notes.Apply(context.Background(), []events.NotifierDef{oldDef, keepDef})
			require.NoError(t, err)

			if tt.old.gate != nil {
				tt.old.entered = make(chan struct{}, 1)

				changes <- change("set", 1)

				await(t, tt.old.entered, "the old notifier to take its change")
			}

			_, err = notes.Apply(context.Background(), tt.after(oldDef, keepDef))
			require.NoError(t, err)

			require.ErrorIs(t, notes.WaitDrains(tt.ctx()), tt.wantErr)

			if tt.old.gate != nil {
				safeClose(tt.old.gate)
				require.NoError(t, notes.WaitDrains(bounded(t)), "the stuck instance ends once it is released")
			}
		})
	}
}

// The public flag set is a view for the streams: the notifiers get a change once, under the flag set that owns the
// flag, and get nothing for the public view (neither the same edit again, nor a deletion because a flag set became
// private). The broadcast hook gets all of them.
func TestNotifications_PublicViewIsForTheStreamsOnly(t *testing.T) {
	t.Parallel()

	recorded := &recordingNotifier{got: make(chan notifier.DiffCache, 8)}

	var (
		mu       sync.Mutex
		hooked   []string
		hookSeen = make(chan struct{}, 8)
	)

	notes, changes := startNotifications(t, &events.NotificationsConfig{
		QueueSize: 8,
		Broadcast: func(c flagruntime.Change) {
			mu.Lock()

			hooked = append(hooked, c.FlagSet)
			mu.Unlock()

			hookSeen <- struct{}{}
		},
	})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("a", "v1", recorded)})
	require.NoError(t, err)

	// an edit of a public flag: the flag set and the public view report it
	changes <- change(pubOneSet, 1)

	changes <- change(flagruntime.PublicName, 1)
	// the flag set became private: the public view reports a deletion
	changes <- change(flagruntime.PublicName, 2)
	// a change of another flag set follows
	changes <- change(keyedSet, 3)

	for range 4 {
		await(t, hookSeen, "the broadcast hook")
	}

	await(t, recorded.got, "the notifier")
	await(t, recorded.got, "the notifier")

	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []string{pubOneSet, flagruntime.PublicName, flagruntime.PublicName, keyedSet}, hooked)
	assert.Equal(t, map[string][]int{pubOneSet: {1}, keyedSet: {3}},
		seqs(t, recorded.received(), map[string]string{"1": pubOneSet, "2": flagruntime.PublicName, "3": keyedSet}),
		"the notifier got each change of a real flag set once, and nothing of the public view")
}

func (g *gatedNotifier) Notify(_ context.Context, diff notifier.DiffCache) error {
	if g.entered != nil {
		select {
		case g.entered <- struct{}{}:
		default:
		}
	}

	if g.gate != nil {
		<-g.gate
	}

	for key := range diff.Added {
		g.log.add(g.label + key)
	}

	if g.got != nil {
		g.got <- struct{}{}
	}

	return nil
}

func addedChange(key string) flagruntime.Change {
	return flagruntime.Change{FlagSet: "set", Diff: notifier.DiffCache{Added: map[string]flagdef.Flag{key: nil}}}
}

// TestNotifications_ReloadKeepsTheOrderOfAFlagSet replaces a notifier while changes are queued for it: the new
// instance calls its notifier only after the old one delivered what it held, so the changes of the flag set keep
// their order across the swap. The test waits for the swap to be published before it sends the next change.
func TestNotifications_ReloadKeepsTheOrderOfAFlagSet(t *testing.T) {
	t.Parallel()

	log := &orderLog{}
	oldN := &gatedNotifier{gate: newGate(t), entered: make(chan struct{}, 1), label: "old-", log: log}
	newN := &gatedNotifier{got: make(chan struct{}, 8), label: "new-", log: log}

	notes := events.NewNotifications(&events.NotificationsConfig{QueueSize: 8})
	changes := make(chan flagruntime.Change)

	require.NoError(t, notes.Start(context.Background(), changes))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = notes.Shutdown(ctx)
	})

	_, err := notes.Apply(
		context.Background(),
		[]events.NotifierDef{events.NewNotifierDef("n", kindWebhook, "v1", oldN)},
	)
	require.NoError(t, err)

	changes <- addedChange("0")

	await(t, oldN.entered, "the old notifier to take change 0")

	changes <- addedChange("1")

	// change 1 is queued behind the one the old notifier holds: the consumer takes the next change only after
	// it dispatched this one, so the fence below proves it
	changes <- addedChange("fence")

	// the consumer takes this one only after it dispatched the fence: the old queue holds changes 1 and the fence
	changes <- fence()

	applied := make(chan struct{})

	go func() {
		defer close(applied)

		_, applyErr := notes.Apply(
			context.Background(),
			[]events.NotifierDef{events.NewNotifierDef("n", kindWebhook, "v2", newN)},
		)
		assert.NoError(t, applyErr)
	}()

	// the swap is published when the old instance is retired and still draining behind its gate
	swapPublished(t, notes)

	changes <- addedChange("2")

	close(oldN.gate)
	await(t, applied, "the reload")
	await(t, newN.got, "the new notifier to get change 2")

	log.mu.Lock()
	defer log.mu.Unlock()

	assert.Equal(t, []string{"old-0", "old-1", "old-fence", "new-2"}, log.order,
		"the changes in order, across the reload: the old instance drains before the new one is called")
}

// TestNotificationsWaitDrainsSeesTheDrainOfAShutdown holds a notifier in its drain while the notifications shut
// down, and calls WaitDrains meanwhile: it waits for that drain, and returns the error of its context when the
// context ends first.
func TestNotificationsWaitDrainsSeesTheDrainOfAShutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ctx          func() context.Context
		beforeResult func(release func())
		wantErr      error
		name         string
		wantOrder    []string
	}{
		{
			name: "the drain ends first", ctx: context.Background,
			beforeResult: func(release func()) { release() },
			wantErr:      nil, wantOrder: []string{gateReleased, waitReturned},
		},
		{
			name: "the context ends first",
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx
			},
			beforeResult: func(func()) {},
			wantErr:      context.Canceled, wantOrder: []string{waitReturned, gateReleased},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := &orderLog{}
			stuck := &gatedNotifier{gate: newGate(t), entered: make(chan struct{}, 1), label: "n-", log: &orderLog{}}

			notes := events.NewNotifications(&events.NotificationsConfig{})
			changes := make(chan flagruntime.Change)

			require.NoError(t, notes.Start(context.Background(), changes))

			var once sync.Once

			release := func() {
				once.Do(func() {
					log.add(gateReleased)
					close(stuck.gate)
				})
			}

			// registered before anything can fail: the notifier is released and the notifications are stopped
			t.Cleanup(func() {
				release()

				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()

				//nolint:errcheck // best-effort cleanup in test teardown
				_ = notes.Shutdown(ctx)
			})

			_, err := notes.Apply(
				context.Background(),
				[]events.NotifierDef{events.NewNotifierDef("n", kindWebhook, "v1", stuck)},
			)
			require.NoError(t, err)

			changes <- addedChange("0")

			await(t, stuck.entered, "the notifier to take its change")

			//nolint:errcheck // best-effort cleanup in test teardown
			go func() { _ = notes.Shutdown(context.Background()) }()

			// the shutdown published the notifier as draining
			require.Eventually(t, func() bool { return notes.Status().Notifiers[0].State == events.StateDraining },
				wait, time.Millisecond, "the shutdown to publish its drains")

			result := make(chan error, 1)
			waitCtx := tt.ctx()

			go func() {
				waitErr := notes.WaitDrains(waitCtx)

				log.add(waitReturned)

				result <- waitErr
			}()

			tt.beforeResult(release)

			resultCtx, cancelResult := context.WithTimeout(t.Context(), wait)
			defer cancelResult()

			select {
			case got := <-result:
				require.ErrorIs(t, got, tt.wantErr)
			case <-resultCtx.Done():
				require.FailNow(t, "timed out waiting for WaitDrains")
			}

			release()

			log.mu.Lock()
			defer log.mu.Unlock()

			assert.Equal(t, tt.wantOrder, log.order)
		})
	}
}

// A broadcast hook that never returns holds the consumer: the shutdown ends at the deadline of its context and says so.
func TestNotifications_Shutdown_BoundedByContext(t *testing.T) {
	t.Parallel()

	rec, lines := newLogRecorder()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	t.Cleanup(func() { close(release) })

	notes, changes := startNotifications(t, &events.NotificationsConfig{
		Logger: slog.New(rec),
		Broadcast: func(flagruntime.Change) {
			entered <- struct{}{}

			<-release
		},
	})

	changes <- change("a", 1)

	await(t, entered, "the hook")

	expired, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, notes.Shutdown(expired))
	assert.Contains(t, strings.Join(lines(), "\n"),
		"the consumer of the changes did not stop before the end of the drain window")
}
