package events_test

import (
	"context"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
)

const (
	kindOther    = "other"
	stepRemove   = "remove"
	stepAdd      = "add"
	stepAddOther = "addOther"
	orderSends   = 150
)

// rxLog is what the receivers of the instances of one notifier name saw, in the order of the calls.
type rxLog struct {
	// entered gets a token when any instance other than the held one starts a call.
	entered chan struct{}
	got     []string
	mu      sync.Mutex
	active  atomic.Int64
	overlap atomic.Bool
}

// rxNotifier is one instance of a notifier name. A held instance waits on its gate inside the call.
type rxNotifier struct {
	log  *rxLog
	hold func() <-chan struct{}
	// entered, when set, gets a token at the first call.
	entered chan struct{}
	// other marks an instance whose first call must not happen while an older instance is held.
	other bool
}

// orderRun is one run of TestNotifications_OrderPerNameAcrossApplies: a held instance of the name "n" and the
// changes handed in so far.
type orderRun struct {
	log     *rxLog
	notes   *events.Notifications
	changes chan<- flagruntime.Change
	gate    chan struct{}
	applied chan error
	wantA   []int
	seq     int
}

// toggleGate is the gate of the held instances: it is open at the start and flips on each toggle.
type toggleGate struct {
	gate chan struct{}
	mu   sync.Mutex
	held bool
}

// randomSim hands in the random steps of one seed.
type randomSim struct {
	notes   *events.Notifications
	changes chan<- flagruntime.Change
	log     *rxLog
	gate    *toggleGate
	seqs    map[string]int
	applies sync.WaitGroup
	live    bool
}

func (l *rxLog) add(entry string) {
	l.mu.Lock()
	l.got = append(l.got, entry)
	l.mu.Unlock()
}

// perSet returns the sequence numbers received for each flag set, in the order of the calls.
func (l *rxLog) perSet(tb testing.TB) map[string][]int {
	tb.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	out := map[string][]int{}

	for _, entry := range l.got {
		set, seq, found := strings.Cut(entry, ":")
		require.True(tb, found, entry)

		n, err := strconv.Atoi(seq)
		require.NoError(tb, err)

		out[set] = append(out[set], n)
	}

	return out
}

func (r *rxNotifier) Notify(_ context.Context, diff notifier.DiffCache) error {
	if r.log.active.Add(1) > 1 {
		r.log.overlap.Store(true)
	}

	defer r.log.active.Add(-1)

	if r.entered != nil {
		select {
		case r.entered <- struct{}{}:
		default:
		}
	}

	if r.other {
		select {
		case r.log.entered <- struct{}{}:
		default:
		}
	}

	if r.hold != nil {
		<-r.hold()
	}

	for key := range diff.Added {
		r.log.add(key)
	}

	return nil
}

func setChange(set string, seq int) flagruntime.Change {
	return flagruntime.Change{
		FlagSet: set,
		Diff:    notifier.DiffCache{Added: map[string]flagdef.Flag{set + ":" + strconv.Itoa(seq): nil}},
	}
}

// swapSeen waits for the swap of an Apply to be published: the name shows an instance in the wanted state.
func swapSeen(tb testing.TB, notes *events.Notifications, wantRunning bool, wantKind string) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		status := notes.Status().Notifiers
		if len(status) != 1 {
			return false
		}

		return (status[0].State == events.StateRunning) == wantRunning && (wantKind == "" || status[0].Kind == wantKind)
	}, wait, time.Millisecond, "the swap to be published")
}

// TestNotifications_OrderPerNameAcrossApplies removes and adds one notifier name again while the old instance still
// holds changes. The rule is order per notifier name: whatever the kind of the instance, a new instance of a name
// calls its notifier only after every older instance of that name ended, so the changes of a flag set reach the
// receiver in order and no two calls of one name run at once.
func TestNotifications_OrderPerNameAcrossApplies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		steps    []string
		released bool
	}{
		{name: "removed then added while the old one is held", steps: []string{stepRemove, stepAdd}},
		{name: "added with another kind", steps: []string{stepRemove, stepAddOther}},
		{
			name:  "chain of removes and adds",
			steps: []string{stepRemove, stepAdd, stepRemove, stepAddOther, stepRemove, stepAdd},
		},
		{name: "the old one ended before the add", steps: []string{stepRemove, stepAdd}, released: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := startOrderRun(t, tt.released)

			for i, step := range tt.steps {
				run.applyStep(t, i, step)
			}

			run.sendWhileLive(t, tt.released)

			run.changes <- fence()

			if !tt.released {
				close(run.gate)
			}

			for range tt.steps {
				require.NoError(t, await(t, run.applied, "the apply"))
			}

			require.NoError(t, run.notes.Shutdown(bounded(t)))

			assert.Equal(
				t,
				map[string][]int{"A": run.wantA, "B": {0, 1}},
				run.log.perSet(t),
				"the order of each flag set",
			)
			assert.False(t, run.log.overlap.Load(), "two calls of one name ran at once")
		})
	}
}

// startOrderRun applies a held instance and gives it the first changes of two flag sets.
func startOrderRun(t *testing.T, released bool) *orderRun {
	t.Helper()

	log := &rxLog{entered: make(chan struct{}, 1)}
	gate := newGate(t)
	held := &rxNotifier{
		log: log, entered: make(chan struct{}, 1),
		hold: func() <-chan struct{} { return gate },
	}

	notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: 1024})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v0", held)})
	require.NoError(t, err)

	if released {
		close(gate)
	}

	changes <- setChange("A", 0)

	await(t, held.entered, "the first change to reach the old instance")

	for _, change := range []flagruntime.Change{
		setChange("A", 1), setChange("B", 0), setChange("A", 2), setChange("B", 1), fence(),
	} {
		changes <- change
	}

	return &orderRun{
		log: log, notes: notes, changes: changes, gate: gate,
		applied: make(chan error, 8), wantA: []int{0, 1, 2}, seq: 3,
	}
}

// applyStep applies one step (remove, add, add with another kind) and, when it added an instance, sends a change
// that only the new instance may deliver.
func (o *orderRun) applyStep(t *testing.T, i int, step string) {
	t.Helper()

	defs := []events.NotifierDef(nil)

	switch step {
	case stepAdd:
		defs = []events.NotifierDef{ndef("n", "v"+strconv.Itoa(i+1), &rxNotifier{log: o.log, other: true})}
	case stepAddOther:
		defs = []events.NotifierDef{
			events.NewNotifierDef("n", kindOther, "v"+strconv.Itoa(i+1), &rxNotifier{log: o.log, other: true}),
		}
	}

	go func() {
		_, applyErr := o.notes.Apply(context.Background(), defs)
		o.applied <- applyErr
	}()

	swapSeen(t, o.notes, defs != nil, map[string]string{stepAddOther: kindOther}[step])

	if defs != nil {
		o.changes <- setChange("A", o.seq)

		o.changes <- fence() // the consumer dispatched the change before the next Apply

		o.wantA = append(o.wantA, o.seq)
		o.seq++
	}
}

// sendWhileLive sends changes while the last instance is live, until a call of an instance that must wait shows
// up, or enough changes.
func (o *orderRun) sendWhileLive(t *testing.T, released bool) {
	t.Helper()

	for range orderSends {
		o.changes <- setChange("A", o.seq)

		o.wantA = append(o.wantA, o.seq)
		o.seq++

		if released {
			continue
		}

		select {
		case <-o.log.entered:
			require.FailNow(t, "an instance called its notifier while an older instance of the name was held")
		default:
		}
	}
}

// TestNotifications_OrderUnderRandomApplies runs a seeded sequence of changes, adds, removes, replaces, holds and
// releases of one notifier name, with the Apply calls overlapping. Whatever the sequence, each flag set reaches the
// receiver in production order, once, no two calls run at once, and every change handed in is counted.
func TestNotifications_OrderUnderRandomApplies(t *testing.T) {
	t.Parallel()

	for _, seed := range []uint64{1, 2, 3, 4, 5, 6} {
		t.Run("seed "+strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()

			gate := newToggleGate()
			log := &rxLog{entered: make(chan struct{}, 1)}
			notes, changes := startNotifications(t, &events.NotificationsConfig{
				QueueSize: 4096, DrainTimeout: 1<<62 - 1,
			})

			rng := rand.New(rand.NewPCG(seed, seed))
			sim := &randomSim{notes: notes, changes: changes, log: log, gate: gate, seqs: map[string]int{}}

			for step := range 300 {
				sim.step(rng, step)
			}

			changes <- fence()

			gate.openIfHeld()
			sim.applies.Wait()
			require.NoError(t, notes.Shutdown(bounded(t)))

			assertRandomOutcome(t, notes, log)
		})
	}
}

func newToggleGate() *toggleGate {
	gate := make(chan struct{})
	close(gate)

	return &toggleGate{gate: gate}
}

func (g *toggleGate) current() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.gate
}

func (g *toggleGate) toggle() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.held {
		close(g.gate)
	} else {
		g.gate = make(chan struct{})
	}

	g.held = !g.held
}

func (g *toggleGate) openIfHeld() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.held {
		close(g.gate)
	}
}

// step does one random action: a change, an add or replace, a remove, or a flip of the gate.
func (s *randomSim) step(rng *rand.Rand, step int) {
	switch pick := rng.IntN(8); {
	case pick < 4:
		set := string(rune(min(max('A'+rng.IntN(3), math.MinInt32), math.MaxInt32)))

		s.changes <- setChange(set, s.seqs[set])

		s.seqs[set]++
	case pick < 6:
		defs := []events.NotifierDef{
			ndef("n", "v"+strconv.Itoa(step), &rxNotifier{log: s.log, hold: s.gate.current}),
		}
		s.live = true

		//nolint:errcheck // error ignored; test checks state, report, or logs
		s.applies.Go(func() { _, _ = s.notes.Apply(context.Background(), defs) })
	case pick == 6 && s.live:
		s.live = false

		//nolint:errcheck // error ignored; test checks state, report, or logs
		s.applies.Go(func() { _, _ = s.notes.Apply(context.Background(), nil) })
	default:
		s.gate.toggle()
	}
}

// assertRandomOutcome checks order, once-only delivery, no overlap and the counters of the notifier.
func assertRandomOutcome(t *testing.T, notes *events.Notifications, log *rxLog) {
	t.Helper()

	status := notes.Status().Notifiers

	var got int

	for set, list := range log.perSet(t) {
		got += len(list)

		for i := 1; i < len(list); i++ {
			assert.Greater(t, list[i], list[i-1], "flag set "+set+" out of order or twice")
		}
	}

	assert.False(t, log.overlap.Load(), "two calls of one name ran at once")

	if len(status) == 1 {
		assert.Equal(t, uint64(got), status[0].Delivered, "every delivery is counted once")
		assert.Zero(t, status[0].Dropped)
	}
}

// swapPublished waits until an instance that left the set is draining: the swap of an Apply is published.
func swapPublished(tb testing.TB, notes *events.Notifications) {
	tb.Helper()

	require.Eventually(tb, func() bool { return notes.WaitDrains(canceled()) != nil }, wait, time.Millisecond,
		"the swap to be published")
}

// TestNotifications_ConsumerEndsWhenTheChannelCloses closes the channel of changes: what was sent is delivered and
// the shutdown that follows is clean.
func TestNotifications_ConsumerEndsWhenTheChannelCloses(t *testing.T) {
	t.Parallel()

	rec := &recordingNotifier{got: make(chan notifier.DiffCache, 2)}
	notes, changes := startNotifications(t, &events.NotificationsConfig{})

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v0", rec)})
	require.NoError(t, err)

	changes <- change("set", 0)

	close(changes)

	await(t, rec.got, "the change")
	require.NoError(t, notes.Shutdown(bounded(t)))
	assert.Equal(t, uint64(1), notes.Status().Notifiers[0].Delivered)
}
