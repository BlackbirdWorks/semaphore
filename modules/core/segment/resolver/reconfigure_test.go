package resolver_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// reconfigure applies a new set of segments at once.
func reconfigure(res *resolver.Resolver, next map[string]resolver.SegmentOptions) error {
	apply, err := res.PrepareReconfigure(nil, next)
	if err != nil {
		return fmt.Errorf("prepare: %w", err)
	}

	apply()

	return nil
}

func TestResolver_Reconfigure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		next         map[string]resolver.SegmentOptions
		wantErr      error
		name         string
		wantBeta     int // entries of beta after the reconfiguration
		wantGamma    int
		wantBetaOff  bool
		wantGammaOff bool
	}{
		{
			name: "nothing changed: every cache keeps its entries",
			next: map[string]resolver.SegmentOptions{
				segBeta: {TTL: time.Minute}, segGamma: {TTL: time.Minute},
			},
			wantBeta: 1, wantGamma: 1,
		},
		{
			name: "one segment changed: only its cache starts empty",
			next: map[string]resolver.SegmentOptions{
				segBeta: {TTL: time.Minute}, segGamma: {TTL: time.Hour},
			},
			wantBeta: 1, wantGamma: 0,
		},
		{
			name: "a segment turned off holds no cache",
			next: map[string]resolver.SegmentOptions{
				segBeta: {TTL: time.Minute}, segGamma: {NoCache: true},
			},
			wantBeta: 1, wantGammaOff: true,
		},
		{
			name: "a size change rebuilds the cache",
			next: map[string]resolver.SegmentOptions{
				segBeta: {TTL: time.Minute, MaxEntries: 5}, segGamma: {TTL: time.Minute},
			},
			wantBeta: 0, wantGamma: 1,
		},
		{
			name:    "an invalid setting is refused and changes nothing",
			next:    map[string]resolver.SegmentOptions{segBeta: {TTL: -time.Second}},
			wantErr: resolver.ErrInvalidOptions, wantBeta: 1, wantGamma: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{data: members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}})}
			res := newResolver(t, store, &resolver.Options{Segments: map[string]resolver.SegmentOptions{
				segBeta: {TTL: time.Minute}, segGamma: {TTL: time.Minute},
			}})

			warm := []segment.Lookup{lk(segBeta, idAlice), lk(segGamma, idAlice)}
			require.NoError(t, res.Contains(context.Background(), warm))

			require.ErrorIs(t, reconfigure(res, tt.next), tt.wantErr)

			status := res.Status().Segments
			assert.Equal(t, tt.wantBeta, status[segBeta].Entries)
			assert.Equal(t, tt.wantGamma, status[segGamma].Entries)
			assert.Equal(t, tt.wantBetaOff, status[segBeta].CacheOff)
			assert.Equal(t, tt.wantGammaOff, status[segGamma].CacheOff)
		})
	}
}

func TestResolver_Contains_LRUOff(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segBeta: {NoCache: true},
	}})

	for range 3 {
		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		require.NoError(t, res.Contains(context.Background(), lookups))
		assert.Equal(t, []segment.State{segment.Member}, states(lookups))
	}

	status := res.Status().Segments[segBeta]

	assert.Len(t, store.callList(), 3, "every lookup goes to the store")
	assert.True(t, status.CacheOff)
	assert.Zero(t, status.Entries)
}

func TestResolver_Status_CacheSettings(t *testing.T) {
	t.Parallel()

	res := newResolver(t, betaStore(), &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segBeta: {TTL: time.Minute, NegativeTTL: 2 * time.Second, MaxEntries: 7, Shards: 2},
	}})

	got := res.Status().Segments[segBeta]
	assert.Equal(t, time.Minute, got.TTL)
	assert.Equal(t, 2*time.Second, got.NegativeTTL)
	assert.Equal(t, 7, got.MaxEntries)
	assert.Equal(t, 2, got.Shards)
	assert.False(t, got.CacheOff)
}

// A segment without a cache still shares one store call between the callers that ask for the same id at once.
func TestResolver_Contains_LRUOffStillCoalesces(t *testing.T) {
	t.Parallel()

	store := betaStore()
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 4)
	res := newResolver(t, store, &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segBeta: {NoCache: true},
	}})

	var wg sync.WaitGroup

	leadLookups := []segment.Lookup{lk(segBeta, idAlice)}

	wg.Go(func() { assert.NoError(t, res.Contains(context.Background(), leadLookups)) })

	<-store.entered // the shared call is in the store

	followLookups := []segment.Lookup{lk(segBeta, idAlice)}

	wg.Go(func() { assert.NoError(t, res.Contains(context.Background(), followLookups)) })

	waitForJoin(t, res, segBeta)
	close(store.gate)
	wg.Wait()

	assert.Equal(t, [][]string{{callAlice}}, store.callList(), "one call for both callers")
	assert.Equal(t, []segment.State{segment.Member}, states(followLookups))
	assert.Equal(t, uint64(1), res.Status().Segments[segBeta].Joined)
	assert.True(t, res.Status().Segments[segBeta].CacheOff)
}

// A reconfiguration keeps the breaker of a segment whose settings did not change, and starts a new one for a segment
// whose settings did.
func TestResolver_Reconfigure_KeepsTheBreakerOfAnUntouchedSegment(t *testing.T) {
	t.Parallel()

	store := &fakeStore{
		data: members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}}),
		fail: errStore,
	}
	settings := map[string]resolver.SegmentOptions{
		segBeta: {BreakerFailures: 1, NoCache: true}, segGamma: {BreakerFailures: 1, NoCache: true},
	}
	res := newResolver(t, store, &resolver.Options{Segments: settings})

	for _, name := range []string{segBeta, segGamma} {
		require.ErrorIs(t, res.Contains(context.Background(), []segment.Lookup{lk(name, idAlice)}), errStore)
	}

	next := map[string]resolver.SegmentOptions{
		segBeta: {BreakerFailures: 1, NoCache: true}, segGamma: {BreakerFailures: 2, NoCache: true},
	}
	require.NoError(t, reconfigure(res, next))

	status := res.Status().Segments
	assert.Equal(t, resolver.BreakerOpen, status[segBeta].Breaker, "an untouched segment keeps its open breaker")
	assert.Equal(t, resolver.BreakerClosed, status[segGamma].Breaker, "a changed segment starts with a new breaker")
}

// PrepareReconfigure changes nothing until the function it returns is called.
func TestResolver_PrepareReconfigure_ChangesNothingUntilApplied(t *testing.T) {
	t.Parallel()

	store := &fakeStore{data: members(map[string][]string{segBeta: {idAlice}})}
	res := newResolver(t, store, &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segBeta: {TTL: time.Minute},
	}})

	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))

	apply, err := res.PrepareReconfigure(nil, map[string]resolver.SegmentOptions{segBeta: {TTL: time.Hour}})
	require.NoError(t, err)

	before := res.Status().Segments[segBeta]
	assert.Equal(t, time.Minute, before.TTL)
	assert.Equal(t, 1, before.Entries)

	apply()

	after := res.Status().Segments[segBeta]
	assert.Equal(t, time.Hour, after.TTL)
	assert.Zero(t, after.Entries)
}

// More shards than entries have no effect: the status shows the shards the cache really has.
func TestResolver_Status_EffectiveShards(t *testing.T) {
	t.Parallel()

	res := newResolver(t, betaStore(), &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segBeta: {MaxEntries: 3, Shards: 1_000_000},
	}})

	assert.Equal(t, 3, res.Status().Segments[segBeta].Shards)
}

// The provider that a reload hands over is the one that answers afterwards: a segment whose key layout changed asks
// the new store, and a reload that hands none keeps the old one.
func TestResolver_PrepareReconfigure_SwapsTheProvider(t *testing.T) {
	t.Parallel()

	oldStore := segmenttest.NewMemorySource(map[string][]string{segBeta: {idAlice}})
	newStore := segmenttest.NewMemorySource(map[string][]string{segBeta: {idAlice}})
	res := newResolver(t, oldStore, &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segBeta: {Identity: "layout-1"},
	}})

	ask := func() {
		t.Helper()

		require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	}

	ask()

	apply, err := res.PrepareReconfigure(newStore, map[string]resolver.SegmentOptions{segBeta: {Identity: "layout-2"}})
	require.NoError(t, err)
	apply()
	ask()

	assert.Equal(t, 1, oldStore.Calls(segmenttest.OpContains), "the old store is not asked again")
	assert.Equal(t, 1, newStore.Calls(segmenttest.OpContains), "the changed segment asks the new store")

	apply, err = res.PrepareReconfigure(nil, map[string]resolver.SegmentOptions{segBeta: {Identity: "layout-3"}})
	require.NoError(t, err)
	apply()
	ask()

	assert.Equal(t, 2, newStore.Calls(segmenttest.OpContains), "no provider handed over: the last one stays")
	assert.Equal(t, 1, oldStore.Calls(segmenttest.OpContains))
}
