package shutdownbound_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/shutdownbound"
)

const grace = 5 * time.Second

// first is the instant of the first Shutdown call in the tests.
func first() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }

// With no deadline on the first call, the grace is counted from that call: a slow drain uses it up.
func TestBound_Remaining(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		sinceFirst    time.Duration
		wantRemaining time.Duration
	}{
		{name: "the store shutdown starts at once", sinceFirst: 0, wantRemaining: grace},
		{name: "a drain that took part of the grace", sinceFirst: 2 * time.Second, wantRemaining: 3 * time.Second},
		{name: "a drain that took all of it", sinceFirst: grace, wantRemaining: 0},
		{name: "a drain that took more", sinceFirst: 2 * grace, wantRemaining: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bound := shutdownbound.Bound{At: first()}

			assert.Equal(t, tt.wantRemaining, bound.Remaining(first().Add(tt.sinceFirst), grace))
		})
	}
}

func TestBound_Context(t *testing.T) {
	t.Parallel()

	far := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		bound        shutdownbound.Bound
		wantDeadline time.Time
		name         string
		wantExpired  bool
	}{
		{
			name:         "a first call with a deadline: the grace counts from the deadline",
			bound:        shutdownbound.Bound{At: first(), Deadline: far},
			wantDeadline: far.Add(grace),
		},
		{
			name:        "a first call without a deadline and a grace that is used up",
			bound:       shutdownbound.Bound{At: first().Add(-2 * grace)},
			wantExpired: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			caller, cancel := context.WithCancel(context.Background())
			cancel() // the context of the caller has ended: the bound is not its

			ctx, release := tt.bound.Context(caller, first(), grace)
			defer release()

			deadline, ok := ctx.Deadline()

			require.True(t, ok, "the context has a deadline")

			if !tt.wantDeadline.IsZero() {
				assert.Equal(t, tt.wantDeadline, deadline)
			}

			assert.Equal(t, tt.wantExpired, ctx.Err() != nil, "ended or not at the start")
		})
	}
}
