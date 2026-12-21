package poller_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

const maxDuration = time.Duration(math.MaxInt64)

// Wait never leaves the range [0, delay]: a rounding to 2^63, a negative floor and a NaN floor give no negative delay.
func TestBackoffWait_Range(t *testing.T) {
	t.Parallel()

	nearOne := math.Nextafter(1, 0)

	tests := []struct {
		name     string
		backoff  poller.Backoff
		failures int
		want     time.Duration
	}{
		{
			name:     "the largest delay with a draw below one",
			backoff:  poller.Backoff{Base: maxDuration, Floor: 0.5, Rand: func() float64 { return nearOne }},
			failures: 1, want: maxDuration,
		},
		{
			name:     "the largest delay with the lowest draw",
			backoff:  poller.Backoff{Base: maxDuration, Floor: 0.5, Rand: func() float64 { return 0 }},
			failures: 1, want: 1 << 62,
		},
		{
			name:     "a negative floor",
			backoff:  poller.Backoff{Base: time.Second, Floor: -1, Rand: func() float64 { return 0 }},
			failures: 1, want: 0,
		},
		{
			name:     "a NaN floor keeps the delay",
			backoff:  poller.Backoff{Base: time.Second, Floor: math.NaN(), Rand: func() float64 { return 0.5 }},
			failures: 1, want: time.Second,
		},
		{
			name:     "a NaN draw is the lowest draw",
			backoff:  poller.Backoff{Base: time.Second, Floor: 0.5, Rand: math.NaN},
			failures: 1, want: 500 * time.Millisecond,
		},
		{
			name:     "no source keeps the delay",
			backoff:  poller.Backoff{Base: time.Second, Floor: 0.5},
			failures: 1, want: time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.backoff.Wait(tt.failures))
		})
	}
}

// The wait between two ticks stays in range for any interval and spread.
func TestRunWaitsInRange(t *testing.T) {
	t.Parallel()

	const interval = 10 * time.Second

	tests := []struct {
		name string
		cfg  poller.Config
		want time.Duration
	}{
		{
			name: "the largest interval with a spread",
			want: maxDuration,
			cfg: poller.Config{
				Interval: maxDuration,
				Spread:   0.5,
				Rand:     func() float64 { return 0.99 },
				Wake:     nil,
				Wait:     nil,
				Ticks:    nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				MinWait:     0,
				StartSpread: 0,
				Immediate:   false,
			},
		},
		{
			name: "the largest interval, no spread",
			want: maxDuration,
			cfg: poller.Config{
				Interval: maxDuration,
				Wake:     nil,
				Wait:     nil,
				Rand:     nil,
				Ticks:    nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				Spread:      0,
				MinWait:     0,
				StartSpread: 0,
				Immediate:   false,
			},
		},
		{
			name: "a NaN spread is none",
			want: interval,
			cfg: poller.Config{
				Interval: interval,
				Spread:   math.NaN(),
				Rand:     func() float64 { return 0.9 },
				Wake:     nil,
				Wait:     nil,
				Ticks:    nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				MinWait:     0,
				StartSpread: 0,
				Immediate:   false,
			},
		},
		{
			name: "an infinite spread is none",
			want: interval,
			cfg: poller.Config{
				Interval: interval,
				Spread:   math.Inf(1),
				Rand:     func() float64 { return 0.9 },
				Wake:     nil,
				Wait:     nil,
				Ticks:    nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				MinWait:     0,
				StartSpread: 0,
				Immediate:   false,
			},
		},
		{
			name: "a negative spread is none",
			want: interval,
			cfg: poller.Config{
				Interval: interval,
				Spread:   -0.5,
				Rand:     func() float64 { return 0.1 },
				Wake:     nil,
				Wait:     nil,
				Ticks:    nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				MinWait:     0,
				StartSpread: 0,
				Immediate:   false,
			},
		},
		{
			name: "a negative infinite spread is none",
			want: interval,
			cfg: poller.Config{
				Interval: interval,
				Spread:   math.Inf(-1),
				Rand:     func() float64 { return 0.1 },
				Wake:     nil,
				Wait:     nil,
				Ticks:    nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				MinWait:     0,
				StartSpread: 0,
				Immediate:   false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			rec := &recorder{cancel: cancel, after: 1}
			cfg := tt.cfg
			cfg.Wait = rec.wait

			err := poller.Run(ctx, &cfg, func(context.Context) error { return nil })

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, []time.Duration{tt.want}, rec.waits)
		})
	}
}
