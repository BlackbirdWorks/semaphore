package clocktest_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const testStep = time.Second

// TestMain pins the clock once for this package, like every package that uses clocktest.
func TestMain(m *testing.M) {
	clocktest.FreezeStepping(testStep)
	m.Run()
}

func TestInstant(t *testing.T) {
	t.Parallel()

	want := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)

	assert.Equal(t, want, clocktest.Instant())
}

func TestFreezeStepping_ClockIsStrictlyIncreasingAndUnique(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		goroutines int
		calls      int
		// wantInstants is the number of distinct instants the calls return: one per call
		wantInstants int
	}{
		{name: "one goroutine", goroutines: 1, calls: 100, wantInstants: 100},
		{name: "concurrent goroutines", goroutines: 8, calls: 100, wantInstants: 800},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex

			seen := map[time.Time]bool{}

			var wg sync.WaitGroup
			for range tt.goroutines {
				wg.Go(func() {
					var previous time.Time

					for range tt.calls {
						now := clock.Now()
						assert.True(t, now.After(previous), "each call is later than the previous one of the goroutine")
						previous = now

						mu.Lock()
						seen[now] = true
						mu.Unlock()
					}
				})
			}

			wg.Wait()

			assert.Len(t, seen, tt.wantInstants, "no two calls return the same instant")

			for now := range seen {
				assert.Zero(
					t,
					now.Sub(clocktest.Instant())%testStep,
					"the instants are Instant plus a multiple of the step",
				)
			}
		})
	}
}

func TestFreezeStepping_ReadingsShareOneCounter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		step func()
		name string
	}{
		{name: "dates step the elapsed reading", step: func() { clock.Now() }},
		{name: "elapsed reads step the dates", step: func() { clock.Mono() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const reads = 1000

			mono := clock.Mono()
			date := clock.Now()

			for range reads {
				tt.step()
			}

			assert.GreaterOrEqual(t, clock.Mono().Sub(mono), reads*testStep, "the elapsed reading moved")
			assert.GreaterOrEqual(t, clock.Now().Sub(date), reads*testStep, "the dates moved")
		})
	}
}
