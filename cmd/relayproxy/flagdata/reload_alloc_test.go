package flagdata_test

import (
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
)

// reloadSamples is how many runs the least figure is taken over without the race detector: the allocations of a reload
// are the same every time, but AllocsPerRun counts the mallocs of the whole process, and the runtime refreshes the
// cache of a type assertion by chance (see TestBuilder_Build_AllocationsBudget), which only ever adds. Under the race
// detector a run takes seconds, so fewer.
const (
	reloadSamples     = 15
	raceReloadSamples = 3
)

// leastAllocs is the allocations that one run of work makes by itself: the least of samples runs.
func leastAllocs(samples int, work func()) float64 {
	previous := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previous)

	runtime.GC()

	least := testing.AllocsPerRun(1, work)

	for range samples - 1 {
		least = min(least, testing.AllocsPerRun(1, work))
	}

	return least
}

// TestConsumer_Reload_AllocationsBudget is the allocation guard of the validation of a reload, through the consumer of
// the flag data, so that the work of validating a flag file (the strict read of the format, the flag check of the
// engine, the list of the keys) is inside what is measured. The guard of the builder
// (TestBuilder_Build_AllocationsBudget) does not see it: the validation runs before the builder, and a reload that
// read the file three more times than needed passed that guard. The flag file holds 1,000 flags (a third of them with
// a query, which the flag check compiles). The rows: a first load; a reload of a file whose bytes changed and no flag
// did; one flag changed; every flag changed; and a rewrite of the same bytes (the date moved), which costs no read of
// the file.
//
// The rule of the budgets is the one of the guard of the builder: the figure that was measured, up to 10% above
// it passes. The test is not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestConsumer_Reload_AllocationsBudget(t *testing.T) {
	const flags = 1000

	base := loadtest.ManyFlagsYAMLChanged(flags, 0)

	tests := []struct {
		name       string
		first      string // the file of the version that the consumer holds
		second     string // the file that the reload brings
		moved      bool   // the second read is the same bytes with a later date
		repeated   bool   // a pass that repeats the first version comes before the reload
		cold       bool   // a consumer that holds nothing
		wantAllocs float64
	}{
		{name: "first load", cold: true, first: base, wantAllocs: 174519},
		{name: "nothing changed", first: base, second: base + "# revision\n", wantAllocs: 68849},
		{name: "one flag changed", first: base, second: loadtest.ManyFlagsYAMLChanged(flags, 1), wantAllocs: 68957},
		{
			name:       "every flag changed",
			first:      base,
			second:     loadtest.ManyFlagsYAMLChanged(flags, flags),
			wantAllocs: 174513,
		},
		{
			name:       "one flag changed after a pass that repeated the file",
			first:      base,
			second:     loadtest.ManyFlagsYAMLChanged(flags, 1),
			repeated:   true,
			wantAllocs: 68957,
		},
		{name: "the same bytes, a later date", first: base, second: base, moved: true, wantAllocs: 447},
	}

	samples := reloadSamples
	if raceBuild {
		samples = raceReloadSamples
	}

	for _, tt := range tests {
		// every run of the work is its own reload: a cold run is a consumer of its own, a warm run goes from one version
		// to the other and back, so that every run changes the file in the same way
		runs := 2*samples + 2
		rigs := make([]*rig, runs)

		for i := range rigs {
			rigs[i] = newRig(t)

			if !tt.cold {
				rigs[i].feed(reloadEvent(tt.first, time.Time{}), pass(setOne))

				if tt.repeated {
					rigs[i].feed(reloadEvent(tt.first, time.Time{}), pass(setOne))
				}
			}
		}

		next := 0
		allocs := leastAllocs(samples, func() {
			current := rigs[next]
			next++

			body, when := tt.second, time.Time{}
			if tt.cold {
				body = tt.first
			}

			if tt.moved {
				when = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
			}

			current.feed(reloadEvent(body, when), pass(setOne))
		})

		require.Empty(t, rigs[0].cons.Status().Invalid, tt.name)
		assert.Equal(t, flags, rigs[0].cons.Status().Flags, tt.name)
		t.Logf("%-32s %v allocations per reload", tt.name, allocs)

		if raceBuild {
			// a reload takes items out of sync.Pools, which the race detector empties at random: the figure under -race is
			// a little above the exact one. The exact figure is asserted by task test-alloc-guard, without the race detector
			assert.GreaterOrEqual(t, allocs, tt.wantAllocs, "%s: a race build allocates at least as much", tt.name)

			continue
		}

		allocguard.Assert(t, "reload, "+tt.name, tt.wantAllocs, allocs)
	}
}

// reloadEvent is the event of the flag set file that names one flag file with the given content, read at the given
// time (zero for none).
func reloadEvent(content string, modified time.Time) flagsource.Event {
	event := setEvent(setOne, setNoName, map[string]string{fileA: content})
	event.Modified = modified

	for i := range event.Files {
		event.Files[i].Modified = modified
	}

	return event
}
