package breaker_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
)

// A refusal tells the state and the cause it was refused on, so that a probe that ends afterwards does not change what
// is told; WouldRefuse tells the same and takes no probe.
func TestBreaker_Refusal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		probeOut  bool
		wantState breaker.State
	}{
		{name: "cooling down", wantState: breaker.Open},
		{name: "the probe is out", probeOut: true, wantState: breaker.HalfOpen},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			start := time.Unix(0, 0).UTC()
			brk := breaker.New(1, time.Second)
			_, gen, _ := brk.Allow(start, nil)
			brk.Record(gen, breaker.TimedOut, start)

			now := start
			if tt.probeOut {
				now = start.Add(time.Second)
				_, gen, _ = brk.Allow(now, nil)
			}

			would, ok := brk.WouldRefuse(now)
			assert.True(t, ok)

			var got breaker.Refusal

			allowed, _, _ := brk.Allow(now, &got)
			assert.False(t, allowed)

			want := breaker.Refusal{State: tt.wantState, Cause: breaker.Cause{Failures: 1, TimedOut: true}}
			assert.Equal(t, want, got)
			assert.Equal(t, want, would)

			if tt.probeOut {
				brk.Record(gen, breaker.Success, now)
				assert.Equal(t, want, got, "the probe that ends later does not change the refusal")
			}
		})
	}
}
