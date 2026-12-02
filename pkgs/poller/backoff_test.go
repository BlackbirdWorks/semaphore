package poller_test

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

const steps = 12

// The reference functions below are the formulas of the loops that [poller.Backoff] replaced, copied as they were. Each
// table proves that the shared type gives the same wait for the first twelve failures, at every jitter value, and at
// the cap.

// refPolling is the backoff of the polling source: the interval doubles from the first failure, up to the cap, and the
// jitter value takes up to half of it.
func refPolling(interval, limit time.Duration, fails int, jitterValue float64) time.Duration {
	exp := min(max(fails, 0), 30)
	ceiling := min(float64(interval)*math.Pow(2, float64(exp)), float64(limit))

	return max(time.Duration(ceiling*(1-jitterValue/2)), time.Second)
}

// refPipeline is the retry backoff of the event pipeline: the first wait is the initial backoff, each next one doubles
// up to the limit, and the wait is half of it plus a random share of the other half.
func refPipeline(initial, limit time.Duration, attempt int, rnd float64) time.Duration {
	if limit <= 0 {
		limit = time.Hour
	}

	backoff := initial
	for range attempt - 1 {
		if backoff >= limit/2 {
			backoff = limit
		} else {
			backoff *= 2
		}
	}

	return time.Duration(float64(backoff) * (0.5 + (1-0.5)*rnd))
}

// refKinesis is the delay of the Kinesis retry before its full jitter.
func refKinesis(base, ceiling time.Duration, attempt int) time.Duration {
	return min(base<<(attempt-1), ceiling)
}

// refSegmentAdmin is the pause of the segment admin sync after failures in a row.
func refSegmentAdmin(interval time.Duration, failures int, limit time.Duration) time.Duration {
	return min(interval<<min(failures, 4), limit)
}

// refEventAccel is the wait after a failed receive of the event accelerator.
func refEventAccel(failures int, rnd float64) time.Duration {
	delay := time.Second
	for range failures - 1 {
		delay = min(delay*2, time.Minute)
	}

	return time.Duration(float64(delay) * (0.5 + (1-0.5)*min(max(rnd, 0), 1)))
}

func TestBackoffMatchesTheFormerFunctions(t *testing.T) {
	t.Parallel()

	jitters := []float64{0, 0.25, 0.5, 0.75, 0.999}

	tests := []struct {
		name string
		run  func(t *testing.T, failures int, jv float64)
	}{
		{"polling source", func(t *testing.T, failures int, jv float64) {
			t.Helper()

			for _, limit := range []time.Duration{5 * time.Minute, 20 * time.Second} {
				b := poller.Backoff{
					Base: 30 * time.Second * 2, Factor: 2, Max: limit, Floor: 0.5, Rand: func() float64 { return 1 - jv },
				}
				got := max(b.Wait(failures), time.Second)

				assert.Equal(t, refPolling(30*time.Second, limit, failures, jv), got, "failures %d limit %s", failures, limit)
			}
		}},
		{"event pipeline", func(t *testing.T, failures int, jv float64) {
			t.Helper()

			for _, limit := range []time.Duration{0, 10 * time.Second, 7 * time.Second} {
				ceiling := limit
				if ceiling <= 0 {
					ceiling = time.Hour
				}

				b := poller.Backoff{Base: 3 * time.Second, Factor: 2, Max: ceiling, Floor: 0.5, Rand: func() float64 { return jv }}

				assert.Equal(t, refPipeline(3*time.Second, limit, failures, jv), b.Wait(failures),
					"attempt %d limit %s", failures, limit)
			}
		}},
		{"kinesis", func(t *testing.T, failures int, _ float64) {
			t.Helper()

			for _, pair := range [][2]time.Duration{
				{100 * time.Millisecond, 2 * time.Second}, {time.Second, 500 * time.Millisecond},
			} {
				got := poller.Backoff{Base: pair[0], Max: pair[1]}.Delay(failures)

				assert.Equal(t, refKinesis(pair[0], pair[1], failures), got, "attempt %d", failures)
			}
		}},
		{"segment admin", func(t *testing.T, failures int, _ float64) {
			t.Helper()

			interval, limit := 15*time.Second, 5*time.Minute

			// the sync pauses the interval itself after zero failures, then doubles up to 1<<4 intervals; the shared
			// type starts at the first failure, so its delay for n failures is the old one for n failures
			got := poller.Backoff{Base: interval * 2, Max: min(interval<<4, limit)}.Delay(failures)

			assert.Equal(t, refSegmentAdmin(interval, failures, limit), got, "failures %d", failures)
		}},
		{"event accelerator", func(t *testing.T, failures int, jv float64) {
			t.Helper()

			b := poller.Backoff{
				Base: time.Second, Factor: 2, Max: time.Minute, Floor: 0.5, Rand: func() float64 { return jv },
			}

			assert.Equal(t, refEventAccel(failures, jv), b.Wait(failures), "failures %d", failures)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for failures := 1; failures <= steps; failures++ {
				for _, jv := range jitters {
					tt.run(t, failures, jv)
				}
			}
		})
	}
}

func TestBackoffDelay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		backoff  poller.Backoff
		failures int
		want     time.Duration
	}{
		{"no failure", poller.Backoff{Base: time.Second}, 0, 0},
		{"no base", poller.Backoff{}, 3, 0},
		{"first is the base", poller.Backoff{Base: time.Second}, 1, time.Second},
		{"default factor is two", poller.Backoff{Base: time.Second}, 4, 8 * time.Second},
		{"factor one is two", poller.Backoff{Base: time.Second, Factor: 1}, 3, 4 * time.Second},
		{"own factor", poller.Backoff{Base: time.Second, Factor: 3}, 3, 9 * time.Second},
		{"capped", poller.Backoff{Base: time.Second, Max: 5 * time.Second}, 10, 5 * time.Second},
		{"no cap does not overflow", poller.Backoff{Base: time.Hour}, 1000, time.Duration(math.MaxInt64)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.backoff.Delay(tt.failures))
		})
	}
}

func TestBackoffWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		backoff poller.Backoff
		want    time.Duration
	}{
		{"no source is no jitter", poller.Backoff{Base: 10 * time.Second, Floor: 0.5}, 10 * time.Second},
		{"floor one is no jitter", poller.Backoff{
			Base: 10 * time.Second, Floor: 1, Rand: func() float64 { return 0 },
		}, 10 * time.Second},
		{"full jitter at zero", poller.Backoff{Base: 10 * time.Second, Rand: func() float64 { return 0 }}, 0},
		{"a value above one is one", poller.Backoff{
			Base: 10 * time.Second, Floor: 0.5, Rand: func() float64 { return 9 },
		}, 10 * time.Second},
		{"a NaN is zero", poller.Backoff{
			Base: 10 * time.Second, Floor: 0.5, Rand: func() float64 { return math.NaN() },
		}, 5 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.backoff.Wait(1))
		})
	}
}
