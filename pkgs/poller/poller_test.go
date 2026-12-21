package poller_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

var errTick = errors.New("tick failed")

// recorder is a Waiter that records the waits and cancels the context after a number of them.
type recorder struct {
	cancel context.CancelFunc
	waits  []time.Duration
	wakes  []bool
	after  int
	mu     sync.Mutex
}

func (r *recorder) wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.waits = append(r.waits, d)
	r.wakes = append(r.wakes, wake != nil)

	if len(r.waits) >= r.after {
		r.cancel()

		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("context: %w", err)
		}

		return nil
	}

	return nil
}

func sequence(values ...float64) func() float64 {
	var mu sync.Mutex

	i := 0

	return func() float64 {
		mu.Lock()
		defer mu.Unlock()

		v := values[min(i, len(values)-1)]
		i++

		return v
	}
}

func TestRunWaits(t *testing.T) {
	t.Parallel()

	const interval = 10 * time.Second

	failFirst := func(n int) func(int) error {
		return func(call int) error {
			if call <= n {
				return errTick
			}

			return nil
		}
	}

	tests := []struct {
		result    func(call int) error
		name      string
		want      []time.Duration
		cfg       poller.Config
		waits     int
		wantTicks int
	}{
		{
			name: "no spread waits the interval",
			cfg: poller.Config{
				Interval:  interval,
				Immediate: true,
				Wake:      nil,
				Wait:      nil,
				Rand:      nil,
				Ticks:     nil,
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
			},
			result:    failFirst(0),
			waits:     3,
			want:      []time.Duration{interval, interval, interval},
			wantTicks: 3,
		},
		{
			name: "not immediate waits before the first tick",
			cfg: poller.Config{Interval: interval, Wake: nil, Wait: nil, Rand: nil, Ticks: nil, Backoff: poller.Backoff{
				Rand:   nil,
				Base:   0,
				Factor: 0,
				Max:    0,
				Floor:  0,
			}, Spread: 0, MinWait: 0, StartSpread: 0, Immediate: false},
			result:    failFirst(0),
			waits:     2,
			want:      []time.Duration{interval, interval},
			wantTicks: 1,
		},
		{
			name: "spread bounds", cfg: poller.Config{
				Interval: interval, Spread: 0.1, Immediate: true, Rand: sequence(0, 0.5, 0.999999999, 2, -1),
				Wake:  nil,
				Wait:  nil,
				Ticks: nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				MinWait:     0,
				StartSpread: 0,
			},
			result: failFirst(0), waits: 5,
			want: []time.Duration{
				9 * time.Second, interval, time.Duration(float64(interval) * (1 + 0.1*(2*0.999999999-1))),
				time.Duration(float64(interval) * 1.1), 9 * time.Second,
			},
			wantTicks: 5,
		},
		{
			name: "min wait",
			cfg: poller.Config{
				Interval:  time.Millisecond,
				MinWait:   time.Second,
				Immediate: true,
				Wake:      nil,
				Wait:      nil,
				Rand:      nil,
				Ticks:     nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				Spread:      0,
				StartSpread: 0,
			},
			result:    failFirst(0),
			waits:     2,
			want:      []time.Duration{time.Second, time.Second},
			wantTicks: 2,
		},
		{
			name: "zero interval is a wait of zero",
			cfg: poller.Config{Immediate: true, Wake: nil, Wait: nil, Rand: nil, Ticks: nil, Backoff: poller.Backoff{
				Rand:   nil,
				Base:   0,
				Factor: 0,
				Max:    0,
				Floor:  0,
			}, Interval: 0, Spread: 0, MinWait: 0, StartSpread: 0},
			result:    failFirst(0),
			waits:     2,
			want:      []time.Duration{0, 0},
			wantTicks: 2,
		},
		{
			name: "backoff grows, caps and resets", cfg: poller.Config{
				Interval: interval, Immediate: true, Backoff: poller.Backoff{Base: time.Second, Max: 5 * time.Second},
				Wake:        nil,
				Wait:        nil,
				Rand:        nil,
				Ticks:       nil,
				Spread:      0,
				MinWait:     0,
				StartSpread: 0,
			},
			result: failFirst(4), waits: 7,
			want: []time.Duration{
				time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, interval, interval, interval,
			},
			wantTicks: 7,
		},
		{
			name: "backoff jitter comes from the backoff source", cfg: poller.Config{
				Interval: interval, Immediate: true,
				Backoff:     poller.Backoff{Base: 2 * time.Second, Floor: 0.5, Rand: sequence(0.5)},
				Wake:        nil,
				Wait:        nil,
				Rand:        nil,
				Ticks:       nil,
				Spread:      0,
				MinWait:     0,
				StartSpread: 0,
			},
			result: failFirst(2), waits: 3, want: []time.Duration{1500 * time.Millisecond, 3 * time.Second, interval},
			wantTicks: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			rec := &recorder{cancel: cancel, after: tt.waits}
			cfg := tt.cfg
			cfg.Wait = rec.wait

			var calls int

			err := poller.Run(ctx, &cfg, func(context.Context) error {
				calls++

				return tt.result(calls)
			})

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, tt.want, rec.waits)
			assert.Equal(t, tt.wantTicks, calls)
		})
	}
}

func TestRunRefusesNegativeInterval(t *testing.T) {
	t.Parallel()

	err := poller.Run(
		t.Context(),
		&poller.Config{Interval: -time.Second, Wake: nil, Wait: nil, Rand: nil, Ticks: nil, Backoff: poller.Backoff{
			Rand:   nil,
			Base:   0,
			Factor: 0,
			Max:    0,
			Floor:  0,
		}, Spread: 0, MinWait: 0, StartSpread: 0, Immediate: false},
		func(context.Context) error {
			require.Fail(t, "no tick")

			return nil
		},
	)

	require.ErrorIs(t, err, poller.ErrInterval)
}

func TestRunStartSpread(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		want    []time.Duration
		rnd     float64
		wakeNil bool
	}{
		{name: "a share of the spread, no wake", rnd: 0.5, want: []time.Duration{5 * time.Second, time.Minute}},
		{name: "a zero phase is skipped", rnd: 0, want: []time.Duration{time.Minute}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			rec := &recorder{cancel: cancel, after: len(tt.want)}
			wake := make(chan struct{}, 1)

			err := poller.Run(ctx, &poller.Config{
				Interval: time.Minute, StartSpread: 10 * time.Second, Immediate: true, Wake: wake,
				Wait: rec.wait, Rand: sequence(tt.rnd),
				Ticks: nil,
				Backoff: poller.Backoff{
					Rand:   nil,
					Base:   0,
					Factor: 0,
					Max:    0,
					Floor:  0,
				},
				Spread:  0,
				MinWait: 0,
			}, func(context.Context) error { return nil })

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, tt.want, rec.waits)

			if len(tt.want) == 2 {
				assert.Equal(t, []bool{false, true}, rec.wakes, "the start phase is not ended by a wake")
			}
		})
	}
}

func TestRunStartSpreadStopped(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	rec := &recorder{cancel: cancel, after: 1}

	err := poller.Run(ctx, &poller.Config{
		Interval: time.Minute, StartSpread: time.Minute, Immediate: true, Wait: rec.wait, Rand: sequence(0.5),
		Wake:  nil,
		Ticks: nil,
		Backoff: poller.Backoff{
			Rand:   nil,
			Base:   0,
			Factor: 0,
			Max:    0,
			Floor:  0,
		},
		Spread:  0,
		MinWait: 0,
	}, func(context.Context) error {
		require.Fail(t, "no tick after a stop in the start phase")

		return nil
	})

	require.ErrorIs(t, err, context.Canceled)
}

func TestRunStops(t *testing.T) {
	t.Parallel()

	t.Run("ErrStop ends with nil", func(t *testing.T) {
		t.Parallel()

		var calls int

		err := poller.Run(t.Context(), &poller.Config{Immediate: true, Wait: func(context.Context, time.Duration,
			<-chan struct{},
		) error {
			return nil
		},
			Wake:  nil,
			Rand:  nil,
			Ticks: nil,
			Backoff: poller.Backoff{
				Rand:   nil,
				Base:   0,
				Factor: 0,
				Max:    0,
				Floor:  0,
			},
			Interval:    0,
			Spread:      0,
			MinWait:     0,
			StartSpread: 0,
		}, func(context.Context) error {
			calls++
			if calls == 3 {
				return poller.ErrStop
			}

			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, 3, calls)
	})

	t.Run("a context that is done never ticks", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := poller.Run(
			ctx,
			&poller.Config{
				Interval:  time.Second,
				Immediate: true,
				Wake:      nil,
				Wait:      nil,
				Rand:      nil,
				Ticks:     nil,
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
			},
			func(context.Context) error {
				require.Fail(t, "no tick")

				return nil
			},
		)

		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("stop during a tick: no tick after Run returns", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())

		var running, calls atomic.Int32

		err := poller.Run(
			ctx,
			&poller.Config{
				Interval:  time.Second,
				Immediate: true,
				Wake:      nil,
				Wait:      nil,
				Rand:      nil,
				Ticks:     nil,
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
			},
			func(context.Context) error {
				running.Add(1)
				calls.Add(1)

				cancel()

				running.Add(-1)

				return nil
			},
		)

		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, int32(0), running.Load())
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("stop during a wait with the default timer", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)

			var calls atomic.Int32

			go func() {
				done <- poller.Run(ctx, &poller.Config{Interval: time.Hour,
					Immediate: true,
					Wake:      nil,
					Wait:      nil,
					Rand:      nil,
					Ticks:     nil,
					Backoff: poller.Backoff{
						Rand:   nil,
						Base:   0,
						Factor: 0,
						Max:    0,
						Floor:  0,
					}, Spread: 0, MinWait: 0, StartSpread: 0},
					func(context.Context) error {
						calls.Add(1)

						return nil
					})
			}()

			synctest.Wait()
			assert.Equal(t, int32(1), calls.Load())

			cancel()
			synctest.Wait()

			require.ErrorIs(t, <-done, context.Canceled)
			assert.Equal(t, int32(1), calls.Load())
		})
	})
}

func TestRunSpacingWithTheDefaultTimer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const interval = time.Minute

		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()

		var times []time.Duration

		done := make(chan struct{})

		go func() {
			defer close(done)

			testhelpers.LogError(
				t,
				poller.Run(
					ctx,
					&poller.Config{
						Interval: interval,
						Spread:   0.1,
						Rand:     sequence(0, 1, 0.5),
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
					func(context.Context) error {
						times = append(times, time.Since(start))
						if len(times) == 3 {
							cancel()
						}

						return nil
					},
				),
			)
		}()

		<-done

		// the first wait is 54s (spread low), the second 66s (spread high, clamped below 1), the third a minute
		require.Len(t, times, 3)
		assert.Equal(t, 54*time.Second, times[0])
		assert.InDelta(t, float64(120*time.Second), float64(times[1]), float64(time.Millisecond))
		assert.Equal(t, times[1]+interval, times[2])
	})
}

func TestRunPokes(t *testing.T) {
	t.Parallel()

	t.Run("a poke ends the wait", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			wake := make(chan struct{}, 1)
			start := time.Now()

			var calls atomic.Int32

			done := make(chan struct{})

			go func() {
				defer close(done)

				testhelpers.LogError(
					t,
					poller.Run(
						ctx,
						&poller.Config{
							Interval:  time.Hour,
							Immediate: true,
							Wake:      wake,
							Wait:      nil,
							Rand:      nil,
							Ticks:     nil,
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
						},
						func(context.Context) error {
							calls.Add(1)

							return nil
						},
					),
				)
			}()

			synctest.Wait()

			wake <- struct{}{}

			synctest.Wait()
			assert.Equal(t, int32(2), calls.Load())
			assert.Equal(t, time.Duration(0), time.Since(start), "no time passed")

			cancel()
			<-done
		})
	})

	t.Run("two pokes during a tick make one more tick", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			wake := make(chan struct{}, 1)

			var calls atomic.Int32

			done := make(chan struct{})

			go func() {
				defer close(done)

				testhelpers.LogError(
					t,
					poller.Run(
						ctx,
						&poller.Config{
							Interval:  time.Hour,
							Immediate: true,
							Wake:      wake,
							Wait:      nil,
							Rand:      nil,
							Ticks:     nil,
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
						},
						func(context.Context) error {
							if calls.Add(1) == 1 {
								for range 2 {
									select {
									case wake <- struct{}{}:
									default:
									}
								}
							}

							return nil
						},
					),
				)
			}()

			synctest.Wait()
			assert.Equal(t, int32(2), calls.Load(), "one extra tick, not two")

			cancel()
			<-done
		})
	})
}

func TestRunTicks(t *testing.T) {
	t.Parallel()

	ticks := make(chan time.Time, 1)
	wake := make(chan struct{}, 1)
	seen := make(chan struct{}, 4)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())

	go func() {
		done <- poller.Run(ctx, &poller.Config{Ticks: ticks, Wake: wake, Wait: nil, Rand: nil, Backoff: poller.Backoff{
			Rand:   nil,
			Base:   0,
			Factor: 0,
			Max:    0,
			Floor:  0,
		}, Interval: 0, Spread: 0, MinWait: 0, StartSpread: 0, Immediate: false}, func(context.Context) error {
			seen <- struct{}{}

			return errTick
		})
	}()

	ticks <- time.Time{}

	<-seen

	wake <- struct{}{}

	<-seen

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

// TestRun_Panic: a tick that panics is logged and counts as a failed pass; the loop goes on.
func TestRun_Panic(t *testing.T) {
	t.Parallel()

	const interval = 10 * time.Second

	tests := []struct {
		name          string
		panics        func(call int) bool
		wantWaits     []time.Duration
		wantTicks     int
		wantPanicLogs int
	}{
		{
			name: "panics once then succeeds", panics: func(call int) bool { return call == 1 }, wantTicks: 4,
			wantWaits:     []time.Duration{time.Second, interval, interval, interval},
			wantPanicLogs: 1,
		},
		{
			name: "panics every time and backs off", panics: func(int) bool { return true }, wantTicks: 4,
			wantWaits:     []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second},
			wantPanicLogs: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx, cancel := context.WithCancel(logctx.With(t.Context(), logger))
			rec := &recorder{cancel: cancel, after: 4}
			cfg := poller.Config{
				Interval: interval, Immediate: true, Wait: rec.wait,
				Backoff:     poller.Backoff{Base: time.Second, Max: 5 * time.Second},
				Wake:        nil,
				Rand:        nil,
				Ticks:       nil,
				Spread:      0,
				MinWait:     0,
				StartSpread: 0,
			}

			var calls int

			err := poller.Run(ctx, &cfg, func(context.Context) error {
				calls++
				if tt.panics(calls) {
					panic("boom")
				}

				return nil
			})

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, tt.wantTicks, calls)
			assert.Equal(t, tt.wantWaits, rec.waits)

			var panics int

			for _, entry := range logs.All() {
				fields := entry.ContextMap()

				assert.Equal(t, slog.LevelError, entry.Level)
				assert.Equal(t, panicguard.Message, entry.Message)
				assert.Equal(t, "string", fields["panicType"])
				assert.Contains(t, fields["stack"], "goroutine")

				panics++
			}

			assert.Equal(t, tt.wantPanicLogs, panics)
		})
	}
}

// TestRun_PanicThenStop: a pass that panics while the context ends leaves the loop with the context error.
func TestRun_PanicThenStop(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() {
		done <- poller.Run(ctx, &poller.Config{Immediate: true,
			Interval: time.Hour,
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
			}, Spread: 0, MinWait: 0, StartSpread: 0}, func(context.Context) error {
			cancel()
			panic("boom")
		})
	}()

	bound, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-bound.Done():
		assert.Fail(t, "the loop did not stop after a panicking pass")
	}
}

func TestWaitAndTicker(t *testing.T) {
	t.Parallel()

	t.Run("wait returns for a timer, a wake and a context", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			require.NoError(t, poller.Wait(t.Context(), time.Second, nil))

			wake := make(chan struct{}, 1)
			wake <- struct{}{}

			require.NoError(t, poller.Wait(t.Context(), time.Hour, wake))

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, poller.Wait(ctx, time.Hour, nil), context.Canceled)
		})
	})

	t.Run("the ticker ticks and stops", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(*testing.T) {
			ticks, stop := poller.NewTicker(time.Second)
			defer stop()

			<-ticks
			<-ticks
		})
	})
}

// TestRefused: a refused configuration is told from the end of a context.
func TestRefused(t *testing.T) {
	t.Parallel()

	tick := func(context.Context) error { return nil }
	badBackoff := poller.Config{
		Backoff:     poller.Backoff{Base: -time.Second},
		Wake:        nil,
		Wait:        nil,
		Rand:        nil,
		Ticks:       nil,
		Interval:    0,
		Spread:      0,
		MinWait:     0,
		StartSpread: 0,
		Immediate:   false,
	}

	tests := []struct {
		name  string
		cfg   poller.Config
		ended bool
		want  bool
	}{
		{
			"a negative interval",
			poller.Config{Interval: -time.Second, Wake: nil, Wait: nil, Rand: nil, Ticks: nil, Backoff: poller.Backoff{
				Rand:   nil,
				Base:   0,
				Factor: 0,
				Max:    0,
				Floor:  0,
			}, Spread: 0, MinWait: 0, StartSpread: 0, Immediate: false},
			false,
			true,
		},
		{"a negative base", badBackoff, false, true},
		{"a refused schedule on an ended context", badBackoff, true, true},
		{
			"the end of the context",
			poller.Config{Interval: time.Second, Wake: nil, Wait: nil, Rand: nil, Ticks: nil, Backoff: poller.Backoff{
				Rand:   nil,
				Base:   0,
				Factor: 0,
				Max:    0,
				Floor:  0,
			}, Spread: 0, MinWait: 0, StartSpread: 0, Immediate: false},
			true,
			false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			if tt.ended {
				cancel()
			}

			defer cancel()

			err := poller.Run(ctx, &tt.cfg, tick)

			require.Error(t, err)
			assert.Equal(t, tt.want, poller.Refused(err))
		})
	}

	assert.False(t, poller.Refused(nil))
}
