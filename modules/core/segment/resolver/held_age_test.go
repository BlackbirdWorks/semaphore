package resolver_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// A held set is used while it is younger than the TTL, on the time of the lookup, whether or not a step runs: at the
// TTL it is not used and is dropped, and the lookups go to the store one id at a time.
func TestResolver_Held_AgeOnTheAnswerPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantStates    []segment.State
		advance       time.Duration
		wantContains  int
		wantHeld      bool
		wantHeldAfter bool
	}{
		{
			name: "a fresh set answers", advance: 0, wantStates: []segment.State{segment.Member, segment.NotMember},
			wantContains: 0, wantHeld: true, wantHeldAfter: true,
		},
		{
			name: "one tick before the TTL it answers", advance: heldTTL - 1,
			wantStates: []segment.State{segment.Member, segment.NotMember}, wantContains: 0, wantHeld: true,
			wantHeldAfter: true,
		},
		{
			name: "at the TTL it is not used and is dropped", advance: heldTTL,
			wantStates: []segment.State{segment.Member, segment.NotMember}, wantContains: 1, wantHeld: true,
			wantHeldAfter: false,
		},
		{
			name: "one tick past the TTL it is not used and is dropped", advance: heldTTL + 1,
			wantStates: []segment.State{segment.Member, segment.NotMember}, wantContains: 1, wantHeld: true,
			wantHeldAfter: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore("a")
			clk := newStepClock()
			res := newHeldResolver(t, store, clk, nil)

			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
			require.Equal(t, tt.wantHeld, res.Status().Segments[heldSeg].Held)

			// no step runs: the clock moves and the lookups alone find the age
			clk.Advance(tt.advance)

			assert.Equal(t, tt.wantStates, askHeld(t, res, "a", "zzz"))
			assert.Equal(t, tt.wantContains, store.counts()[0], "the lookups that reached the store")
			assert.Equal(t, tt.wantHeldAfter, res.Status().Segments[heldSeg].Held)
		})
	}
}

// The store hangs in the read of the set: the clock passes the TTL, the held set stops answering, and when the read
// ends and the next step succeeds the set is held again.
func TestResolver_Held_HungReadStopsTheSet(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a", "b")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
	require.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"))
	require.Zero(t, store.counts()[0])

	gate, entered := make(chan struct{}), make(chan struct{})

	store.with(func(h *heldStore) { h.gate, h.entered = gate, entered })
	clk.Advance(heldNegTTL)

	done := make(chan error, 1)
	stepAt := clk.Now()

	go func() { done <- res.RefreshHeld(t.Context(), stepAt, store, store) }()

	<-entered // the read is blocked in the store

	clk.Advance(heldTTL - heldNegTTL - 1)
	assert.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"), "younger than the TTL: from the set")
	assert.Zero(t, store.counts()[0])

	clk.Advance(1 + heldNegTTL) // the set is now older than the TTL while the read still hangs
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
	assert.Equal(t, 1, store.counts()[0], "the set no longer answers")
	assert.False(t, res.Status().Segments[heldSeg].Held)

	close(gate)
	require.NoError(t, <-done)

	// the step that hung read the set at the time it started, which is already old: the next step holds it afresh
	store.with(func(h *heldStore) { h.gate, h.entered = nil, nil })
	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
	assert.True(t, res.Status().Segments[heldSeg].Held)

	before := store.counts()[0]

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
	assert.Equal(t, before, store.counts()[0], "answered from the set again")
}

// A store that fails: the set answers until it is TTL old, then the lookups follow the store, and when the store is
// back the next step holds the set again and the lookups need no round trip.
func TestResolver_Held_RecoveryAfterExpiry(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

	store.with(func(h *heldStore) { h.sizeErr = errHeldStore })
	clk.Advance(heldTTL)

	require.ErrorIs(t, res.RefreshHeld(t.Context(), clk.Now(), store, store), errHeldStore)
	assert.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"))
	assert.Equal(t, 1, store.counts()[0], "expired: asked one id at a time")
	assert.False(t, res.Status().Segments[heldSeg].Held)

	store.with(func(h *heldStore) { h.sizeErr = nil })
	clk.Advance(heldNegTTL)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
	assert.True(t, res.Status().Segments[heldSeg].Held)
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
	assert.Equal(t, 1, store.counts()[0], "zero round trips again")
}

// A member longer than the longest id can never be asked: it is not kept, and the other members still are.
func TestResolver_Held_LongMembersAreNotKept(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", resolver.DefaultMaxIDBytes+1)
	store := newHeldStore("a", "b", long)
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

	status := res.Status().Segments[heldSeg]
	assert.True(t, status.Held)
	assert.Equal(t, 2, status.HeldMembers)
	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.NotMember}, askHeld(t, res, "a", "b", "c"))
}

// heldExistsStore is a held store that can tell that a segment is not loaded.
type heldExistsStore struct {
	*heldStore
}

func (e heldExistsStore) Exists(_ context.Context, names []string) ([]segment.State, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	out := make([]segment.State, len(names))
	for i := range names {
		out[i] = segment.Member
		if e.absent {
			out[i] = segment.NotMember
		}
	}

	return out, nil
}

func (e heldExistsStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: e}
}

// A set that is installed clears the memory of a segment found not loaded: when the set is dropped later, the lookups
// ask the store instead of being skipped as not loaded.
func TestResolver_Held_InstallClearsNotLoaded(t *testing.T) {
	t.Parallel()

	const (
		ttl    = 12 * time.Second
		negTTL = 30 * time.Second
	)

	base := newHeldStore()
	base.with(func(h *heldStore) { h.absent, h.unknown = true, true })

	store := heldExistsStore{heldStore: base}
	clk := newStepClock()

	res, err := resolver.New(store, &resolver.Options{
		Segments: map[string]resolver.SegmentOptions{heldSeg: {
			Hold: true, MaxEntries: 3, Shards: 1, TTL: ttl, NegativeTTL: negTTL, Missing: segment.MissingUnknown,
		}},
		Now: clk.Now,
	})
	require.NoError(t, err)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), base, base))
	require.False(t, res.Status().Segments[heldSeg].Held, "missing means unknown: not held")

	clk.Advance(time.Second)
	assert.Equal(t, []segment.State{segment.Unknown}, askHeld(t, res, "a"))
	waitIdle(t, res) // the check follows the answer: the segment is remembered as not loaded for negTTL

	base.with(func(h *heldStore) { h.absent, h.unknown = false, false })
	base.replace("a")
	clk.Advance(ttl - time.Second)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), base, base))
	require.True(t, res.Status().Segments[heldSeg].Held)
	assert.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"))

	clk.Advance(ttl) // the set is TTL old and not used; the memory of not loaded would still run for several seconds
	assert.Equal(t, []segment.State{segment.Member}, askHeld(t, res, "a"))
	assert.Zero(t, res.Status().Segments[heldSeg].NotLoaded, "no lookup was skipped as not loaded")
}

// The time of a step is the clock of the caller (the poll loop counts from the epoch): the age of the set is counted on
// the clock of the resolver, so a step on another time base still holds a set that answers.
func TestResolver_Held_AgeIsOnTheClockOfTheResolver(t *testing.T) {
	t.Parallel()

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.RefreshHeld(t.Context(), time.Unix(0, 0), store, store))
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
	assert.Zero(t, store.counts()[0], "answered from the set")
}

// With a healthy store the set is read again before it is ttl old, so no lookup ever goes to the store: the period is
// the shorter of the negative ttl and half of the ttl.
func TestResolver_Held_HealthyStoreNeverExpires(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		ttl    time.Duration
		negTTL time.Duration
		period time.Duration
	}{
		{
			name: "ttl equal to the negative ttl", ttl: 10 * time.Second, negTTL: 10 * time.Second,
			period: 5 * time.Second,
		},
		{name: "ttl under the negative ttl", ttl: 6 * time.Second, negTTL: 10 * time.Second, period: 3 * time.Second},
		{name: "ttl over the negative ttl", ttl: time.Minute, negTTL: 10 * time.Second, period: 10 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore("a")
			clk := newStepClock()
			res := newHeldResolver(t, store, clk, func(o *resolver.SegmentOptions) {
				o.TTL, o.NegativeTTL = tt.ttl, tt.negTTL
			})

			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

			for i := range 6 {
				// the poll wakes at the due time, not before
				clk.Advance(tt.period - 1)
				require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
				assert.Equal(t, 1+i, store.counts()[2], "not due yet: no read")

				clk.Advance(1)
				require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

				assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, askHeld(t, res, "a", "zzz"))
				assert.Zero(t, store.counts()[0], "no lookup reached the store")
				assert.True(t, res.Status().Segments[heldSeg].Held)
				assert.Equal(t, 2+i, store.counts()[2], "one read at each due time")
			}
		})
	}
}

// The status reports a set as held by the rule of the answer path: not when it is ttl old.
func TestResolver_Held_StatusFollowsTheAge(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		advance     time.Duration
		wantMembers int
		wantHeld    bool
	}{
		{name: "younger than the ttl", advance: heldTTL - 1, wantHeld: true, wantMembers: 1},
		{name: "at the ttl", advance: heldTTL, wantHeld: false, wantMembers: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHeldStore("a")
			clk := newStepClock()
			res := newHeldResolver(t, store, clk, nil)

			require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))
			clk.Advance(tt.advance)

			status := res.Status().Segments[heldSeg]
			assert.Equal(t, tt.wantHeld, status.Held)
			assert.Equal(t, tt.wantMembers, status.HeldMembers)
			assert.Equal(t, tt.wantHeld, !status.HeldAt.IsZero())
		})
	}
}

// Lookups that find the set aged drop it while a step installs a newer one: the newer set must survive. A plain store
// of nil in place of the compare-and-swap loses it whenever a lookup loaded the aged set before the install; the
// rounds repeat the race and the race detector watches it.
func TestResolver_Held_AgedDropKeepsANewerSet(t *testing.T) {
	t.Parallel()

	const (
		rounds  = 300
		askers  = 4
		perPass = 20
	)

	store := newHeldStore("a")
	clk := newStepClock()
	res := newHeldResolver(t, store, clk, nil)

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), store, store))

	for range rounds {
		clk.Advance(heldTTL) // the set is aged for every lookup of the round, and the step is due

		var (
			wg     sync.WaitGroup
			failed atomic.Int64
		)

		for range askers {
			wg.Go(func() {
				for range perPass {
					lookups := []segment.Lookup{{Segment: heldSeg, ID: "a"}}
					if res.Contains(t.Context(), lookups) != nil || lookups[0].State != segment.Member {
						failed.Add(1)
					}
				}
			})
		}

		wg.Go(func() {
			if res.RefreshHeld(t.Context(), clk.Now(), store, store) != nil {
				failed.Add(1)
			}
		})
		wg.Wait()

		require.Zero(t, failed.Load(), "every lookup answered a member and the step worked")

		// whatever the order, the step installed a set read at this instant: it is not lost to a late drop
		require.True(t, res.Status().Segments[heldSeg].Held)
	}
}
