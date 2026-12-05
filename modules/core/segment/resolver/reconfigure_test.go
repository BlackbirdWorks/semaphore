package resolver_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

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

			require.ErrorIs(t, res.Reconfigure(tt.next), tt.wantErr)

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
