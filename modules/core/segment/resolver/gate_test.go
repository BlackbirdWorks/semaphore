package resolver_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// capped is a resolver behind a gate, over a store that holds every call until the test lets it go.
type capped struct {
	res     *resolver.Resolver
	store   *fakeStore
	elapsed *atomic.Int64
}

func newCapped(t *testing.T, gate *resolver.Gate, seg *resolver.SegmentOptions) *capped {
	t.Helper()

	store := betaStore()
	store.gate, store.entered = make(chan struct{}, 8), make(chan struct{}, 8)
	elapsed := &atomic.Int64{}
	seg.NoCache = true

	return &capped{
		store: store, elapsed: elapsed,
		res: newResolver(t, store, &resolver.Options{
			Gate: gate, Default: *seg,
			Now: func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
		}),
	}
}

// begin starts a call that stays at the store, and returns the function that ends it.
func (c *capped) begin(ctx context.Context, t *testing.T, id string) func() error {
	t.Helper()

	lookups := []segment.Lookup{lk(segBeta, id)}
	flight, err := c.res.Begin(ctx, lookups)
	require.NoError(t, err)
	require.NotNil(t, flight, "the call waits for the store")
	<-c.store.entered

	return func() error {
		c.store.gate <- struct{}{}

		return flight.Wait(ctx)
	}
}

// The cap of a connection: a call over it does not wait and is not sent; unset and 0 are no cap.
func TestGate_Limit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		limit     int
		wantOver  bool
		wantCalls int
	}{
		{name: "zero is no cap", limit: 0, wantCalls: 2},
		{name: "a negative limit is no cap", limit: -1, wantCalls: 2},
		{name: "under the cap", limit: 2, wantCalls: 2},
		{name: "over the cap", limit: 1, wantOver: true, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newCapped(t, resolver.NewGate("audiences", tt.limit), &resolver.SegmentOptions{BreakerFailures: 1})
			first := rig.begin(t.Context(), t, idAlice)
			second := []segment.Lookup{lk(segBeta, "bob")}

			if tt.wantOver {
				var note resolver.RefusalNote

				for range 3 {
					err := rig.res.Contains(resolver.WithRefusalNote(t.Context(), &note), second)
					require.ErrorIs(t, err, resolver.ErrOverLimit)
					assert.Equal(t, segment.Unknown, second[0].State)
				}

				connection, limit, ok := note.Limit()
				assert.True(t, ok)
				assert.Equal(t, "audiences", connection)
				assert.Equal(t, 1, limit)

				_, broke := note.Refusal()
				assert.False(t, broke, "a refusal of the cap counts for no breaker")
				assert.Equal(t, resolver.BreakerClosed, rig.res.Status().Segments[segBeta].Breaker)
				require.NoError(t, first())
			} else {
				end := rig.begin(t.Context(), t, "bob")

				require.NoError(t, first())
				require.NoError(t, end())
			}

			assert.Len(t, rig.store.callList(), tt.wantCalls)

			// the place is free again, and a refusal was not cached
			require.NoError(t, rig.begin(t.Context(), t, "carol")())
		})
	}
}

// The places are of the calls: a lookup that joins a call takes none, one call with several lookups takes one, and the
// resolvers of one gate share them.
func TestGate_Places(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(t *testing.T, rig, other *capped, first func() error)
		name string
	}{
		{
			name: "a lookup that shares a running call",
			run: func(t *testing.T, rig, _ *capped, first func() error) {
				t.Helper()

				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				joined, err := rig.res.Begin(t.Context(), lookups)
				require.NoError(t, err)
				require.NoError(t, first())
				require.NoError(t, joined.Wait(t.Context()))
				assert.Equal(t, segment.Member, lookups[0].State)
				assert.Len(t, rig.store.callList(), 1)
			},
		},
		{
			name: "the resolver of another flag set",
			run: func(t *testing.T, _, other *capped, first func() error) {
				t.Helper()

				err := other.res.Contains(t.Context(), []segment.Lookup{lk(segBeta, "bob")})
				require.ErrorIs(t, err, resolver.ErrOverLimit)
				require.NoError(t, first())
				assert.Empty(t, other.store.callList())
			},
		},
		{
			name: "one call of two lookups takes one place",
			run: func(t *testing.T, rig, _ *capped, first func() error) {
				t.Helper()

				require.NoError(t, first())

				lookups := []segment.Lookup{lk(segBeta, "bob"), lk(segBeta, "carol")}

				rig.store.gate <- struct{}{}

				require.NoError(t, rig.res.Contains(t.Context(), lookups))
				assert.Len(t, rig.store.callList(), 2, "one round trip for both")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gate := resolver.NewGate("audiences", 1)
			rig := newCapped(t, gate, &resolver.SegmentOptions{})
			other := newCapped(t, gate, &resolver.SegmentOptions{})

			tt.run(t, rig, other, rig.begin(t.Context(), t, idAlice))
		})
	}
}

// A full cap spends no probe: an open breaker refuses as before, and one whose probe is due stays open.
func TestGate_FullCapTakesNoProbe(t *testing.T) {
	t.Parallel()

	gate := resolver.NewGate("audiences", 1)
	rig := newCapped(t, gate, &resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Second})
	holder := newCapped(t, gate, &resolver.SegmentOptions{})

	rig.store.fail = errStore
	require.ErrorIs(t, rig.begin(t.Context(), t, idAlice)(), errStore)

	rig.store.fail = nil
	end := holder.begin(t.Context(), t, idAlice)
	ask := func() error { return rig.res.Contains(t.Context(), []segment.Lookup{lk(segBeta, "bob")}) }

	require.ErrorIs(t, ask(), resolver.ErrCircuitOpen, "open: the breaker refuses, not the cap")

	rig.elapsed.Store(int64(2 * time.Second))
	require.ErrorIs(t, ask(), resolver.ErrOverLimit)
	assert.Equal(t, resolver.BreakerOpen, rig.res.Status().Segments[segBeta].Breaker)

	require.NoError(t, end())
	require.NoError(t, rig.begin(t.Context(), t, "bob")(), "the probe")
	assert.Equal(t, resolver.BreakerClosed, rig.res.Status().Segments[segBeta].Breaker)
}

// One warning when the refusals begin, one information line when a call starts a quiet period after the last one, and
// no line for each request.
func TestGate_Lines(t *testing.T) {
	t.Parallel()

	const (
		over  = "level=WARN msg=\"segment lookups are over the concurrency limit of the connection"
		again = "level=INFO msg=\"segment lookups are within the concurrency limit of the connection again"
	)

	var lines lineBuffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&lines, nil)))
	rig := newCapped(t, resolver.NewGate("audiences", 1), &resolver.SegmentOptions{})

	overload := func() {
		first := rig.begin(ctx, t, idAlice)

		for range 2 {
			require.ErrorIs(t,
				rig.res.Contains(ctx, []segment.Lookup{lk(segBeta, "bob")}), resolver.ErrOverLimit)
		}

		require.NoError(t, first())
	}

	for range 3 {
		overload()
		rig.elapsed.Add(int64(9 * time.Second))
	}

	assert.Equal(t, 1, strings.Count(lines.String(), over))
	assert.Contains(t, lines.String(), "connection=audiences limit=1")
	assert.Zero(t, strings.Count(lines.String(), again), "the refusals go on")

	rig.elapsed.Add(int64(time.Second))
	require.NoError(t, rig.begin(ctx, t, "carol")())
	require.NoError(t, rig.begin(ctx, t, "dave")())
	assert.Equal(t, 1, strings.Count(lines.String(), again))

	overload()
	assert.Equal(t, 2, strings.Count(lines.String(), over), "they begin again")
}
