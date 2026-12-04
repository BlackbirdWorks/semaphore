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

// rxLog is what the receivers of the instances of one notifier name saw, in the order of the calls.
type rxLog struct {
	// entered gets a token when any instance other than the held one starts a call.
	entered chan struct{}
	got     []string
	mu      sync.Mutex
	active  atomic.Int64
	overlap atomic.Bool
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

// rxNotifier is one instance of a notifier name. A held instance waits on its gate inside the call.
type rxNotifier struct {
	log  *rxLog
	hold func() <-chan struct{}
	// entered, when set, gets a token at the first call.
	entered chan struct{}
	// other marks an instance whose first call must not happen while an older instance is held.
	other bool
}

func (r *rxNotifier) Notify(diff notifier.DiffCache) error {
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

	const (
		kindOther    = "other"
		stepRemove   = "remove"
		stepAdd      = "add"
		stepAddOther = "addOther"
		steps        = 150
	)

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

			log := &rxLog{entered: make(chan struct{}, 1)}
			gate := newGate(t)
			held := &rxNotifier{
				log: log, entered: make(chan struct{}, 1),
				hold: func() <-chan struct{} { return gate },
			}

			notes, changes := startNotifications(t, &events.NotificationsConfig{QueueSize: 1024})

			_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v0", held)})
			require.NoError(t, err)

			if tt.released {
				close(gate)
			}

			changes <- setChange("A", 0)

			await(t, held.entered, "the first change to reach the old instance")

			for _, held := range []flagruntime.Change{
				setChange("A", 1), setChange("B", 0), setChange("A", 2), setChange("B", 1), fence(),
			} {
				changes <- held
			}

			applied := make(chan error, len(tt.steps))
			wantA := []int{0, 1, 2}
			seq := 3

			for i, step := range tt.steps {
				defs := []events.NotifierDef(nil)

				switch step {
				case stepAdd:
					defs = []events.NotifierDef{ndef("n", "v"+strconv.Itoa(i+1), &rxNotifier{log: log, other: true})}
				case stepAddOther:
					defs = []events.NotifierDef{
						events.NewNotifierDef(
							"n",
							kindOther,
							"v"+strconv.Itoa(i+1),
							&rxNotifier{log: log, other: true},
						),
					}
				}

				go func() {
					_, applyErr := notes.Apply(context.Background(), defs)
					applied <- applyErr
				}()

				swapSeen(t, notes, defs != nil, map[string]string{stepAddOther: kindOther}[step])

				if defs != nil {
					changes <- setChange("A", seq)

					changes <- fence() // the consumer dispatched the change before the next Apply

					wantA = append(wantA, seq)
					seq++
				}
			}

			// the last instance is live: send until a call of an instance that must wait shows up, or enough changes
			for range steps {
				changes <- setChange("A", seq)

				wantA = append(wantA, seq)
				seq++

				if !tt.released {
					select {
					case <-log.entered:
						require.FailNow(
							t,
							"an instance called its notifier while an older instance of the name was held",
						)
					default:
					}
				}
			}

			changes <- fence()

			if !tt.released {
				close(gate)
			}

			for range tt.steps {
				require.NoError(t, await(t, applied, "the apply"))
			}

			require.NoError(t, notes.Shutdown(bounded(t)))

			assert.Equal(t, map[string][]int{"A": wantA, "B": {0, 1}}, log.perSet(t), "the order of each flag set")
			assert.False(t, log.overlap.Load(), "two calls of one name ran at once")
		})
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

			var (
				gateMu sync.Mutex
				gate   = make(chan struct{})
			)

			close(gate)

			current := func() <-chan struct{} {
				gateMu.Lock()
				defer gateMu.Unlock()

				return gate
			}

			log := &rxLog{entered: make(chan struct{}, 1)}
			notes, changes := startNotifications(t, &events.NotificationsConfig{
				QueueSize: 4096, DrainTimeout: 1<<62 - 1,
			})

			rng := rand.New(rand.NewPCG(seed, seed))
			seqs := map[string]int{}

			var applies sync.WaitGroup

			held := false
			live := false

			for step := range 300 {
				switch pick := rng.IntN(8); {
				case pick < 4:
					set := string(rune(min(max('A'+rng.IntN(3), math.MinInt32), math.MaxInt32)))

					changes <- setChange(set, seqs[set])

					seqs[set]++
				case pick < 6:
					defs := []events.NotifierDef{
						ndef("n", "v"+strconv.Itoa(step), &rxNotifier{log: log, hold: current}),
					}
					live = true

					applies.Go(func() { _, _ = notes.Apply(context.Background(), defs) })
				case pick == 6 && live:
					live = false

					applies.Go(func() { _, _ = notes.Apply(context.Background(), nil) })
				default:
					gateMu.Lock()

					if held {
						close(gate)
					} else {
						gate = make(chan struct{})
					}

					held = !held

					gateMu.Unlock()
				}
			}

			changes <- fence()

			gateMu.Lock()

			if held {
				close(gate)
			}

			gateMu.Unlock()

			applies.Wait()
			require.NoError(t, notes.Shutdown(bounded(t)))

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
		})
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
