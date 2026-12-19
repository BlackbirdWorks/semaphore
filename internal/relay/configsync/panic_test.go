package configsync_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// panicThenWork is a refresher that panics on its first call.
type panicThenWork struct{ calls int }

func (p *panicThenWork) Refresh(context.Context) (service.RefreshOutcome, error) {
	p.calls++
	if p.calls == 1 {
		panic("refresh failed")
	}

	return service.RefreshOutcome{}, nil
}

// TestGate_RefresherPanic: a refresher that panics fails that check (the request that waits is released and told so),
// and the next check runs: the gate and the process live on.
func TestGate_RefresherPanic(t *testing.T) {
	t.Parallel()

	var clk manualClock

	gate := newGate(t, &clk, newTimers())
	refresher := &panicThenWork{}

	bound, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	assert.False(t, gate.CheckNow(bound, refresher, ""), "the check that panicked did not finish")
	require.NoError(t, bound.Err(), "the request was released, not held until its bound")

	clk.advance(2 * time.Hour)

	assert.True(t, gate.CheckNow(bound, refresher, ""))
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (p *panicThenWork) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return p.Refresh(ctx)
}
