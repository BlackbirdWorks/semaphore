package resolver_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// stepClock is the clock of one resolver: it only moves when the test advances it.
type stepClock struct {
	now time.Time
	mu  sync.Mutex
}

func newStepClock() *stepClock { return &stepClock{now: clocktest.Instant()} }

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *stepClock) Advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(by)
}

func TestResolver_Contains_CacheLifetime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		id          string
		opts        resolver.Options
		advance     time.Duration
		wantCalls   int
		wantEntries int
		wantState   segment.State
	}{
		{
			name: "a member just before the default TTL", id: idAlice, advance: resolver.DefaultTTL - 1,
			wantState: segment.Member, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a member at the default TTL", id: idAlice, advance: resolver.DefaultTTL,
			wantState: segment.Member, wantCalls: 2, wantEntries: 1,
		},
		{
			name: "a non member just before the default negative TTL", id: idZed,
			advance: resolver.DefaultNegativeTTL - 1, wantState: segment.NotMember, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a non member at the default negative TTL", id: idZed, advance: resolver.DefaultNegativeTTL,
			wantState: segment.NotMember, wantCalls: 2, wantEntries: 1,
		},
		{
			name: "a member just before its own TTL", id: idAlice, advance: time.Minute - 1,
			opts:      resolver.Options{Default: resolver.SegmentOptions{TTL: time.Minute}},
			wantState: segment.Member, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a member at its own TTL", id: idAlice, advance: time.Minute,
			opts:      resolver.Options{Default: resolver.SegmentOptions{TTL: time.Minute}},
			wantState: segment.Member, wantCalls: 2, wantEntries: 1,
		},
		{
			name: "a segment that the options do not name takes the default settings", id: idAlice,
			opts: resolver.Options{
				Segments: map[string]resolver.SegmentOptions{"other": {TTL: time.Second}},
				Default:  resolver.SegmentOptions{TTL: time.Minute},
			},
			advance: time.Second, wantState: segment.Member, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a segment that the options name takes its own settings", id: idAlice,
			opts: resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segBeta: {TTL: time.Second}},
				Default:  resolver.SegmentOptions{TTL: time.Minute},
			},
			advance: time.Second, wantState: segment.Member, wantCalls: 2, wantEntries: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newStepClock()
			store := betaStore()
			tt.opts.Now = clk.Now
			res := newResolver(t, store, &tt.opts)

			first := []segment.Lookup{lk(segBeta, tt.id)}
			require.NoError(t, res.Contains(context.Background(), first))

			clk.Advance(tt.advance)

			second := []segment.Lookup{lk(segBeta, tt.id)}
			require.NoError(t, res.Contains(context.Background(), second))

			assert.Equal(t, []segment.State{tt.wantState}, states(second))
			assert.Len(t, store.callList(), tt.wantCalls)
			assert.Equal(t, tt.wantEntries, res.Status().Segments[segBeta].Entries)
		})
	}
}

func TestResolver_Contains_BreakerCooldown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr       error
		name          string
		opts          resolver.Options
		failures      int
		advance       time.Duration
		wantCalls     int
		wantOpened    uint64
		wantHalfOpen  uint64
		wantClosed    uint64
		wantBreaker   resolver.BreakerState
		healBeforeTry bool
	}{
		{
			name: "four failures leave the breaker closed", failures: 3,
			wantBreaker: resolver.BreakerClosed, wantErr: errStore, wantCalls: 4,
		},
		{
			name: "the default threshold opens the breaker", failures: 5,
			wantErr: resolver.ErrCircuitOpen, wantBreaker: resolver.BreakerOpen, wantCalls: 5, wantOpened: 1,
		},
		{
			name: "the breaker is still open just before the default cool-down", failures: 5,
			advance: resolver.DefaultBreakerCooldown - 1, wantErr: resolver.ErrCircuitOpen,
			wantBreaker: resolver.BreakerOpen, wantCalls: 5, wantOpened: 1,
		},
		{
			name: "a probe goes through at the default cool-down and fails again", failures: 5,
			advance: resolver.DefaultBreakerCooldown, wantErr: errStore, wantBreaker: resolver.BreakerOpen,
			wantCalls: 6, wantOpened: 2, wantHalfOpen: 1,
		},
		{
			name: "a probe that succeeds closes the breaker", failures: 5, healBeforeTry: true,
			advance: resolver.DefaultBreakerCooldown, wantBreaker: resolver.BreakerClosed, wantCalls: 6,
			wantOpened: 1, wantHalfOpen: 1, wantClosed: 1,
		},
		{
			name: "a threshold and a cool-down of its own", failures: 1, healBeforeTry: true, advance: time.Minute,
			opts: resolver.Options{
				Default: resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Minute},
			},
			wantBreaker: resolver.BreakerClosed, wantCalls: 2, wantOpened: 1, wantHalfOpen: 1, wantClosed: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newStepClock()
			counters := &resolver.Counters{}
			store := betaStore()
			store.Fail()

			tt.opts.Now = clk.Now
			tt.opts.Observer = counters
			tt.opts.Default.NoCache = true
			res := newResolver(t, store, &tt.opts)

			for i := range tt.failures {
				err := res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
				require.ErrorIs(t, err, errStore, "failure %d", i)
			}

			clk.Advance(tt.advance)

			if tt.healBeforeTry {
				store.Heal()
			}

			lookups := []segment.Lookup{lk(segBeta, idAlice)}
			err := res.Contains(context.Background(), lookups)

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, []segment.State{segment.Member}, states(lookups))
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			stats := counters.Snapshot()

			assert.Equal(t, tt.wantBreaker, res.Status().Segments[segBeta].Breaker)
			assert.Len(t, store.callList(), tt.wantCalls)
			assert.Equal(t, tt.wantOpened, stats.BreakerOpened)
			assert.Equal(t, tt.wantHalfOpen, stats.BreakerHalfOpened)
			assert.Equal(t, tt.wantClosed, stats.BreakerClosed)
		})
	}
}

// deadlineStore records how long the context of its call has left.
type deadlineStore struct {
	segment.NoCapabilities

	*fakeStore

	left    time.Duration
	hasLeft bool
}

func (s *deadlineStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	deadline, ok := ctx.Deadline()

	s.mu.Lock()
	s.left, s.hasLeft = time.Until(deadline), ok
	s.mu.Unlock()

	return s.fakeStore.Contains(ctx, lookups)
}

func TestResolver_Contains_CallTimeout(t *testing.T) {
	t.Parallel()

	const slack = time.Second // what the real time may take between the call and the read of its deadline

	tests := []struct {
		name        string
		opts        resolver.Options
		wantTimeout time.Duration
	}{
		{name: "the default", wantTimeout: resolver.DefaultCallTimeout},
		{name: "its own", opts: resolver.Options{CallTimeout: time.Hour}, wantTimeout: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &deadlineStore{fakeStore: betaStore()}
			res := newResolver(t, store, &tt.opts)

			require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))

			store.mu.Lock()
			defer store.mu.Unlock()

			assert.True(t, store.hasLeft, "the call has a deadline")
			assert.LessOrEqual(t, store.left, tt.wantTimeout)
			assert.Greater(t, store.left, tt.wantTimeout-slack)
		})
	}
}
