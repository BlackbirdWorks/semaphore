package resolver_test

import (
	"context"
	"errors"
	"iter"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const (
	heldSeg    = "held"
	heldNegTTL = 10 * time.Second
	heldTTL    = time.Minute
)

var errHeldStore = errors.New("held store failure")

// heldStore is a store that counts what it is asked: the lookups, the sizes and the reads of the members. It is the
// Provider, the Sizer and the SnapshotSource of one segment set.
type heldStore struct {
	segment.NoCapabilities

	sizeErr error
	gate    chan struct{}
	entered chan struct{}
	set     map[string]bool
	// failAfter fails the read of the members after that many members when it is above zero.
	failAfter int
	contains  int
	sizes     int
	scans     int
	mu        sync.Mutex
	absent    bool
	unknown   bool
	// interrupts is how many reads of the members end with segment.ErrScanInterrupted.
	interrupts int
}

type growingSizer struct {
	*heldStore

	size int
}

func newHeldStore(ids ...string) *heldStore {
	store := &heldStore{set: map[string]bool{}}
	for _, id := range ids {
		store.set[id] = true
	}

	return store
}

func (h *heldStore) Contains(_ context.Context, lookups []segment.Lookup) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.contains++

	for i := range lookups {
		switch {
		case h.absent && h.unknown:
		case h.set[lookups[i].ID]:
			lookups[i].State = segment.Member
		default:
			lookups[i].State = segment.NotMember
		}
	}

	return nil
}

func (h *heldStore) Size(_ context.Context, _ string) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.sizes++

	if h.sizeErr != nil {
		return 0, h.sizeErr
	}

	if h.absent {
		return 0, nil
	}

	return len(h.set), nil
}

func (*heldStore) Version(_ context.Context, _ string) (string, error) { return "v", nil }

func (h *heldStore) Members(_ context.Context, _ string) iter.Seq2[string, error] {
	h.mu.Lock()
	h.scans++
	ids := slices.Sorted(maps.Keys(h.set))
	failAfter, gate, entered, absent := h.failAfter, h.gate, h.entered, h.absent

	interrupt := h.interrupts > 0
	if interrupt {
		h.interrupts--
	}

	h.mu.Unlock()

	return func(yield func(string, error) bool) {
		if absent {
			yield("", segment.ErrSegmentMissing)

			return
		}

		if interrupt {
			interrupted(yield)

			return
		}

		for i, id := range ids {
			if failAfter > 0 && i >= failAfter {
				yield("", errHeldStore)

				return
			}

			if i == 1 && gate != nil {
				entered <- struct{}{}

				<-gate
			}

			if !yield(id, nil) {
				return
			}
		}
	}
}

// interrupted is the read of a moved scan: a member that is no longer in the set, then the end of the scan.
func interrupted(yield func(string, error) bool) {
	if yield("gone", nil) {
		yield("", segment.ErrScanInterrupted)
	}
}

func (h *heldStore) replace(ids ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.set = map[string]bool{}
	for _, id := range ids {
		h.set[id] = true
	}
}

func (h *heldStore) with(update func(*heldStore)) {
	h.mu.Lock()
	defer h.mu.Unlock()

	update(h)
}

// counts returns the lookups, the sizes and the scans so far.
func (h *heldStore) counts() [3]int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return [3]int{h.contains, h.sizes, h.scans}
}

// newHeldResolver is a resolver of one segment with the options of the test, on the clock of the test.
func newHeldResolver(
	t *testing.T, store *heldStore, clk *stepClock, mutate func(*resolver.SegmentOptions),
) *resolver.Resolver {
	t.Helper()

	opts := resolver.SegmentOptions{
		Hold: true, MaxEntries: 3, Shards: 1, TTL: heldTTL, NegativeTTL: heldNegTTL,
	}
	if mutate != nil {
		mutate(&opts)
	}

	res, err := resolver.New(store, &resolver.Options{
		Segments: map[string]resolver.SegmentOptions{heldSeg: opts}, Now: clk.Now,
	})
	require.NoError(t, err)

	return res
}

// askHeld looks up the ids and returns their states in order.
func askHeld(t *testing.T, res *resolver.Resolver, ids ...string) []segment.State {
	t.Helper()

	lookups := make([]segment.Lookup, len(ids))
	for i, id := range ids {
		lookups[i] = segment.Lookup{Segment: heldSeg, ID: id}
	}

	require.NoError(t, res.Contains(context.Background(), lookups))

	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

func TestResolver_RefreshHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate      func(*resolver.SegmentOptions)
		name        string
		members     []string
		wantMembers int
		wantCalls   int
		absent      bool
		unknown     bool
		wantMiss    segment.State
		wantHeld    bool
	}{
		{
			name: "a set that fits is held", members: []string{"a", "b", "c"}, wantHeld: true, wantMembers: 3,
			wantMiss: segment.NotMember,
		},
		{
			name: "a set of one member over the capacity is not held", members: []string{"a", "b", "c", "d"},
			wantMiss: segment.NotMember, wantCalls: 1,
		},
		{
			name: "a set at a capacity of one", members: []string{"a"}, wantHeld: true, wantMembers: 1,
			wantMiss: segment.NotMember, mutate: func(o *resolver.SegmentOptions) { o.MaxEntries = 1 },
		},
		{
			name: "a missing set means no member, so it is held empty", absent: true, wantHeld: true,
			wantMiss: segment.NotMember,
		},
		{
			name: "a missing set means unknown, so it is asked", absent: true, unknown: true, wantCalls: 1,
			mutate:   func(o *resolver.SegmentOptions) { o.Missing = segment.MissingUnknown },
			wantMiss: segment.Unknown,
		},
		{
			name: "a segment that is not allowed to hold is asked", members: []string{"a"}, wantCalls: 1,
			mutate: func(o *resolver.SegmentOptions) {
				o.Hold = false
			},
			wantMiss: segment.NotMember,
		},
		{
			name: "a segment without a cache is asked", members: []string{"a"}, wantCalls: 1,
			mutate:   func(o *resolver.SegmentOptions) { o.NoCache = true },
			wantMiss: segment.NotMember,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore(tt.members...)
			store.with(func(h *heldStore) { h.absent, h.unknown = tt.absent, tt.unknown })

			clk := newStepClock()
			res := newHeldResolver(t, store, clk, tt.mutate)
			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

			// a hit and a miss: the member (or its absence) and an id that no set has
			got := askHeld(t, res, "a", "zzz")

			wantHit := segment.NotMember
			if len(tt.members) > 0 && tt.members[0] == "a" {
				wantHit = segment.Member
			}

			if tt.unknown {
				wantHit = segment.Unknown
			}

			assert.Equal(t, []segment.State{wantHit, tt.wantMiss}, got)
			assert.Equal(t, tt.wantCalls, store.counts()[0], "the lookups that reached the store")

			status := res.Status().Segments[heldSeg]
			assert.Equal(t, tt.wantHeld, status.Held)
			assert.Equal(t, tt.wantMembers, status.HeldMembers)

			if tt.wantHeld {
				assert.Equal(t, clock.Now(), status.HeldAt)
				assert.Zero(t, status.Entries, "the cache and the set never both hold a copy")
			} else {
				assert.True(t, status.HeldAt.IsZero())
			}
		})
	}
}

func TestResolver_RefreshHeld_Lifecycle(t *testing.T) {
	t.Parallel()

	steps := []struct {
		name        string
		replace     []string
		advance     time.Duration
		wantScans   int
		wantMembers int
		wantA       segment.State
		wantB       segment.State
		wantC       segment.State
		wantHeld    bool
	}{
		{
			name: "pulled in", replace: []string{"a", "b"}, wantA: segment.Member, wantB: segment.Member,
			wantC: segment.NotMember, wantScans: 1, wantMembers: 2, wantHeld: true,
		},
		{
			name: "an equal size change is not seen before one period", replace: []string{"a", "c"},
			advance: heldNegTTL - 1, wantA: segment.Member, wantB: segment.Member, wantC: segment.NotMember,
			wantScans: 1, wantMembers: 2, wantHeld: true,
		},
		{
			name: "an equal size change is seen after one period", advance: 1, wantA: segment.Member,
			wantB: segment.NotMember, wantC: segment.Member, wantScans: 2, wantMembers: 2, wantHeld: true,
		},
		{
			name: "it grows past the capacity and is dropped", replace: []string{"a", "b", "c", "d"},
			advance: heldNegTTL, wantA: segment.Member, wantB: segment.Member, wantC: segment.Member,
			wantScans: 2, wantMembers: 0, wantHeld: false,
		},
		{
			name: "it shrinks under the capacity and is pulled in again", replace: []string{"b"},
			advance: heldNegTTL, wantA: segment.NotMember, wantB: segment.Member, wantC: segment.NotMember,
			wantScans: 3, wantMembers: 1, wantHeld: true,
		},
	}

	store := newHeldStore("a", "b")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	for _, step := range steps {
		if step.replace != nil {
			store.replace(step.replace...)
		}

		clk.Advance(step.advance)
		require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store), step.name)

		assert.Equal(t, []segment.State{step.wantA, step.wantB, step.wantC}, askHeld(t, res, "a", "b", "c"), step.name)
		assert.Equal(t, step.wantScans, store.counts()[2], step.name)

		status := res.Status().Segments[heldSeg]
		assert.Equal(t, step.wantHeld, status.Held, step.name)
		assert.Equal(t, step.wantMembers, status.HeldMembers, step.name)
	}
}

func TestResolver_RefreshHeld_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		failure func(*heldStore)
		name    string
	}{
		{name: "the size check fails", failure: func(h *heldStore) { h.sizeErr = errHeldStore }, wantErr: errHeldStore},
		{name: "the read fails midway", failure: func(h *heldStore) { h.failAfter = 1 }, wantErr: errHeldStore},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore("a", "b", "c")
			clk := newStepClock()
			res := newHeldResolver(t, store, clk, nil)

			store.with(tt.failure)

			err := res.RefreshHeld(t.Context(), clk.Now(), store, store)
			require.ErrorIs(t, err, tt.wantErr)

			// nothing partial is used: the lookups go to the store and get the right answers
			assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
			assert.Equal(t, 1, store.counts()[0])
			assert.False(t, res.Status().Segments[heldSeg].Held)

			// before the next due time nothing is tried; at it, the store is asked again and the set is pulled in
			store.with(func(h *heldStore) { h.sizeErr, h.failAfter = nil, 0 })
			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
			assert.False(t, res.Status().Segments[heldSeg].Held, "not due yet")

			clk.Advance(heldNegTTL)
			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
			assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
			assert.Equal(t, 1, store.counts()[0], "answered from the set")
			assert.True(t, res.Status().Segments[heldSeg].Held)
		})
	}
}

// A held set that cannot be read again keeps answering for the TTL, as cached answers do while the store is down, and
// is dropped after it.
func TestResolver_RefreshHeld_FailedRecheck(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
	require.True(t, res.Status().Segments[heldSeg].Held)

	store.with(func(h *heldStore) { h.sizeErr = errHeldStore })
	store.replace("b") // the store has moved on, but it cannot be read

	clk.Advance(heldNegTTL)
	require.ErrorIs(t, res.RefreshHeld(t.Context(), clk.Now(), store, store), errHeldStore)
	assert.True(t, res.Status().Segments[heldSeg].Held, "served through the outage")
	assert.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"))
	assert.Zero(t, store.counts()[0])

	clk.Advance(heldTTL)
	require.ErrorIs(t, res.RefreshHeld(t.Context(), clk.Now(), store, store), errHeldStore)
	assert.False(t, res.Status().Segments[heldSeg].Held, "older than the TTL")
	assert.Equal(t, []segment.State{segment.NotMember}, askHeld(t, res, "a"))
	assert.Equal(t, 1, store.counts()[0])
}

func TestResolver_RefreshHeld_LookupsDuringALoadAreAsked(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a", "b")
	store.with(func(h *heldStore) {
		h.gate, h.entered = make(chan struct{}), make(chan struct{}, 1)
	})

	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)
	done := make(chan error, 1)

	go func() { done <- res.RefreshHeld(context.Background(), clk.Now(), store, store) }()

	<-store.entered // the load is under way, halfway through the members

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
	assert.Equal(t, 1, store.counts()[0], "the lookups were asked: no load has completed")
	assert.False(t, res.Status().Segments[heldSeg].Held)

	close(store.gate)
	require.NoError(t, <-done)

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
	assert.Equal(t, 1, store.counts()[0], "answered from the set once the load completed")
	assert.True(t, res.Status().Segments[heldSeg].Held)
}

func TestResolver_RefreshHeld_ChangesOfTheVersionAndInvalidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		drop func(*resolver.Resolver)
		name string
	}{
		{name: "a new version", drop: func(r *resolver.Resolver) { r.SetVersion(heldSeg, "v2") }},
		{name: "an invalidation", drop: func(r *resolver.Resolver) { r.Invalidate(heldSeg) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore("a")
			clk := newStepClock()
			res := newHeldResolver(t, store, clk, func(o *resolver.SegmentOptions) { o.Versioned = true })

			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
			require.True(t, res.Status().Segments[heldSeg].Held)

			store.replace("b")
			tt.drop(res)

			status := res.Status().Segments[heldSeg]
			assert.False(t, status.Held)

			// the lookups are asked at once, and the set is read again at the next step, before the period is over
			assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, askHeld(t, res, "a", "b"))
			assert.Equal(t, 1, store.counts()[0])

			wait, due := res.HeldWait(clk.Now())
			assert.True(t, due)
			assert.LessOrEqual(t, wait, time.Duration(0))

			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
			assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, askHeld(t, res, "a", "b"))
			assert.Equal(t, 1, store.counts()[0], "answered from the new set")
		})
	}
}

func TestResolver_HeldWait(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	wait, due := res.HeldWait(clk.Now())
	assert.True(t, due)
	assert.Equal(t, time.Duration(0), wait, "never read: due now")

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
	clk.Advance(3 * time.Second)

	wait, due = res.HeldWait(clk.Now())
	assert.True(t, due)
	assert.Equal(t, heldNegTTL-3*time.Second, wait)

	plain, err := resolver.New(store, &resolver.Options{})
	require.NoError(t, err)

	_, due = plain.HeldWait(clk.Now())
	assert.False(t, due, "no segment holds its set")
}

func TestResolver_RefreshHeld_Closed(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.Shutdown(t.Context()))
	require.ErrorIs(t, res.RefreshHeld(t.Context(), clk.Now(), store, store), resolver.ErrClosed)
	assert.Zero(t, store.counts()[1])
}

func TestResolver_RefreshHeld_EndedContext(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, res.RefreshHeld(ctx, clk.Now(), store, store), context.Canceled)
	assert.Zero(t, store.counts()[1])
}

// A set that grows while it is read is not held.
func TestResolver_RefreshHeld_GrowsWhileRead(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a", "b", "c", "d")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	// the size check says 3 (the capacity); the read then sees a fourth member
	sizer := growingSizer{heldStore: store, size: 3}
	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), sizer, store))
	assert.False(t, res.Status().Segments[heldSeg].Held)
	assert.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"))
	assert.Equal(t, 1, store.counts()[0])
}

func (g growingSizer) Size(context.Context, string) (int, error) { return g.size, nil }

// A set that is deleted between the size check and the read is held as an empty one when a missing set means no
// member, and is not held when it means Unknown.
func TestResolver_RefreshHeld_DeletedWhileRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		missing  segment.MissingKey
		wantHeld bool
	}{
		{name: "a missing set means no member", missing: segment.MissingNotMember, wantHeld: true},
		{name: "a missing set means unknown", missing: segment.MissingUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore()
			store.with(func(h *heldStore) { h.absent = true })

			clk := newStepClock()
			res := newHeldResolver(t, store, clk, func(o *resolver.SegmentOptions) { o.Missing = tt.missing })

			// the size check said 2 a moment ago; the read finds nothing
			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), growingSizer{heldStore: store, size: 2}, store))
			assert.Equal(t, tt.wantHeld, res.Status().Segments[heldSeg].Held)
		})
	}
}

// An Invalidate that runs while the set is read wins: the set that was read is not installed, and the next step reads
// again at once.
func TestResolver_RefreshHeld_InvalidatedWhileRead(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a", "b")
	store.with(func(h *heldStore) {
		h.gate, h.entered = make(chan struct{}), make(chan struct{}, 1)
	})

	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)
	done := make(chan error, 1)

	go func() { done <- res.RefreshHeld(context.Background(), clk.Now(), store, store) }()

	<-store.entered
	res.Invalidate(heldSeg)
	close(store.gate)

	require.NoError(t, <-done)
	assert.False(t, res.Status().Segments[heldSeg].Held)

	wait, due := res.HeldWait(clk.Now())
	assert.True(t, due)
	assert.Equal(t, time.Duration(0), wait, "due at once")
}

// The next due time is the earliest of the segments that hold their set.
func TestResolver_HeldWait_EarliestOfTheSegments(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()

	res, err := resolver.New(store, &resolver.Options{
		Now: clk.Now,
		Segments: map[string]resolver.SegmentOptions{
			"slow":  {Hold: true, NegativeTTL: time.Minute, TTL: time.Minute},
			"fast":  {Hold: true, NegativeTTL: 10 * time.Second, TTL: time.Minute},
			"plain": {NegativeTTL: time.Second},
		},
	})
	require.NoError(t, err)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

	wait, due := res.HeldWait(clk.Now())
	assert.True(t, due)
	assert.Equal(t, 10*time.Second, wait)

	// a reload that replaces a segment is skipped by the step that began before it
	reconfigure, err := res.PrepareReconfigure(store, map[string]resolver.SegmentOptions{
		"fast": {Hold: true, NegativeTTL: time.Second},
	})
	require.NoError(t, err)
	reconfigure()

	wait, due = res.HeldWait(clk.Now())
	assert.True(t, due)
	assert.Equal(t, time.Duration(0), wait, "the new object of the segment was never read")
}

// TestResolver_RefreshHeld_Interrupted pins that a whole read that was interrupted starts again with nothing of the
// read before, a bounded number of times.
func TestResolver_RefreshHeld_Interrupted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		interrupts int
		wantErr    bool
		wantScans  int
		wantHeld   int
	}{
		{name: "once", interrupts: 1, wantScans: 2, wantHeld: 2},
		{name: "more often than the bound", interrupts: 9, wantErr: true, wantScans: 1 + segment.MaxScanRestarts},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore("a", "b")
			store.interrupts = tt.interrupts
			clk := newStepClock()
			res := newHeldResolver(t, store, clk, nil)

			err := res.RefreshHeld(context.Background(), clk.Now(), store, store)

			assert.Equal(t, tt.wantErr, errors.Is(err, segment.ErrScanInterrupted))
			assert.Equal(t, tt.wantScans, store.scans)
			assert.Equal(t, tt.wantHeld, res.Status().Segments[heldSeg].HeldMembers)
		})
	}
}
