package corehttp_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

// A request that holds the flag set of a runtime that a swap replaces before it counts its answer must still count
// it: the exporters keep seeing it, once. The request routed in the old generation and answered from it, so the count
// is of that generation, every flag it held included.
func TestAdapter_UsageOfAnAnswerAcrossASwap(t *testing.T) {
	t.Parallel()

	// the first generation holds flag-0 to flag-2; the live one holds flag-0 only
	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))

	adapter := corehttp.NewAdapter(rig.core)
	adapter.UsageWith(rig.core.Usage())

	held, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	replaced := rig.core.Holder().Load()

	rig.flags[flagsObject] = []byte(loadtest.ManyFlagsYAML(1))
	rig.publish(t)
	rig.poll(t)
	require.NotSame(t, replaced, rig.core.Holder().Load(), "the swap happened")

	counter := held.Capabilities().Usage

	counter.CountUsage(keyZero) // a flag of both generations
	counter.CountUsage(keyOne)  // a flag only the replaced generation had, answered by it
	counter.CountUsage("nope")  // a flag nothing has: no record below

	counter.CountUsageList([]string{keyZero})

	got := rig.endWindow(t, time.Minute, 2)
	assert.Equal(t, map[string]int64{keyFlag0: 2, keyFlag1: 1}, recordCounts(got), "every answer is counted once")

	// a request that comes after the swap meets the live generation: a flag it removed is refused
	next, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	next.Capabilities().Usage.CountUsage(keyOne) // the live generation has no such flag: it is not counted

	after := rig.endWindow(t, 2*time.Minute, 0)
	assert.Empty(t, recordCounts(after), "the live generation counts nothing for a flag it removed")
}

// Requests that route while the runtime is replaced are answered from a live table: none meets a view without usage
// counters, and every answer is counted once. The swaps run under load, so a request that loaded a runtime a swap
// then replaced is routed again (most runs reach that); the invariant holds in every run.
func TestAdapter_UsageOfRequestsDuringSwaps(t *testing.T) {
	t.Parallel()

	const (
		workers = 8
		swaps   = 30
	)

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))

	adapter := corehttp.NewAdapter(rig.core)
	adapter.UsageWith(rig.core.Usage())

	type tally struct{ calls, failed int64 }

	var (
		wg      sync.WaitGroup
		stop    = make(chan struct{})
		tallies [workers]tally
	)

	for worker := range workers {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				view, err := adapter.FlagSet(tenantKey)
				if err != nil {
					tallies[worker].failed++

					continue
				}

				// flag-0 is in every generation, so every call must be counted
				tallies[worker].calls++

				view.Capabilities().Usage.CountUsage(keyZero)
			}
		})
	}

	for i := range swaps {
		rig.flags[flagsObject] = []byte(loadtest.ManyFlagsYAML(2 + i%2))
		rig.publish(t)
		rig.poll(t)
	}

	close(stop)
	wg.Wait()

	var sum tally

	for _, one := range tallies {
		sum.calls += one.calls
		sum.failed += one.failed
	}

	assert.Zero(t, sum.failed, "every request finds its flag set")

	got := rig.endWindow(t, time.Minute, 1)
	assert.Equal(t, sum.calls, recordCounts(got)[keyFlag0], "no count is lost")
}
