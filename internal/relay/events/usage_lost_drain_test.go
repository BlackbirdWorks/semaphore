package events_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// TestDispatcher_UsageLostNeverGoesDownWhileAnInstanceDrains: the usage lost by the exporters of a name is the sum of
// the finished instances and of every live one, the draining ones too, each counted once. Replacing exporter A (7
// lost) by B keeps 7 while A drains (it may count more in its final flush), and the reading never goes down, also at
// the instant A finishes and its count moves from the live sum to the finished one.
func TestDispatcher_UsageLostNeverGoesDownWhileAnInstanceDrains(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	fac.stopGate = newGate(t)
	fac.stopEntered = make(chan struct{}, 4)

	disp := startDispatcher(t, fac, &events.DispatcherConfig{})

	var first, second atomic.Int64

	first.Store(7)

	one := def("a", "v1")
	one.UsageLost = first.Load

	_, err := disp.Apply(context.Background(), []events.ExporterDef{one})
	require.NoError(t, err)

	two := def("a", "v2")
	two.UsageLost = second.Load

	// Apply waits for the drain of A, which is held: it returns after the gate opens
	applied := make(chan error, 1)

	go func() {
		_, applyErr := disp.Apply(context.Background(), []events.ExporterDef{two})
		applied <- applyErr
	}()

	await(t, fac.stopEntered, "the drain of the first instance")

	assert.EqualValues(t, 7, statusOf(t, new(disp.Status()), "a").UsageLost, "A drains: its 7 stay in the name")
	assert.InDelta(t, 7, find(t, gather(t, disp)["semaphore_exporter_usage_lost_total"],
		map[string]string{labelExporter: "a", labelKind: kindFile}).value, 0, "the counter of the metric holds too")

	var (
		reads []int64
		stop  = make(chan struct{})
		done  sync.WaitGroup
	)

	done.Go(func() {
		for {
			reads = append(reads, statusOf(t, new(disp.Status()), "a").UsageLost)

			select {
			case <-stop:
				return
			default:
				runtime.Gosched()
			}
		}
	})

	first.Store(9)  // lost in the final flush of A
	second.Store(2) // lost by B

	close(fac.stopGate)
	require.NoError(t, await(t, applied, "the replacement to return"))
	waitDrains(t, disp)
	close(stop)
	done.Wait()

	require.NotEmpty(t, reads)
	assert.IsNonDecreasing(t, reads, "the reported count never goes down")
	assert.EqualValues(t, 11, statusOf(t, new(disp.Status()), "a").UsageLost, "9 of A once, 2 of B")
}

// TestDispatcher_UsageLostCountsEveryDrainingInstance: two replacements in a row leave two instances draining; the
// name counts both of them and the live one, whatever snapshot of the set a reader took.
func TestDispatcher_UsageLostCountsEveryDrainingInstance(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	fac.stopGate = newGate(t)
	fac.stopEntered = make(chan struct{}, 4)

	disp := startDispatcher(t, fac, &events.DispatcherConfig{})

	lost := [3]*atomic.Int64{new(atomic.Int64), new(atomic.Int64), new(atomic.Int64)}
	lost[0].Store(7)
	lost[1].Store(3)
	lost[2].Store(1)

	applied := make(chan error, 2)

	for i, identity := range []string{"v1", "v2", "v3"} {
		next := def("a", identity)
		next.UsageLost = lost[i].Load

		if i == 0 {
			_, err := disp.Apply(context.Background(), []events.ExporterDef{next})
			require.NoError(t, err)

			continue
		}

		go func() {
			_, err := disp.Apply(context.Background(), []events.ExporterDef{next})
			applied <- err
		}()

		await(t, fac.stopEntered, "the drain of the replaced instance")
	}

	assert.EqualValues(t, 11, statusOf(t, new(disp.Status()), "a").UsageLost, "two draining instances and the live one")

	close(fac.stopGate)
	require.NoError(t, await(t, applied, "the first replacement"))
	require.NoError(t, await(t, applied, "the second replacement"))
	waitDrains(t, disp)

	assert.EqualValues(t, 11, statusOf(t, new(disp.Status()), "a").UsageLost, "each one counted once when they finish")
}
