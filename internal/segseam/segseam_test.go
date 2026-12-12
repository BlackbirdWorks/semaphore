package segseam_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segseam"
)

var (
	errHook  = errors.New("hook")
	errOuter = errors.New("outer wait")
	errInner = errors.New("inner wait")
)

func TestWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		ctx     func(t *testing.T) context.Context
		name    string
	}{
		{
			name: "no hook sleeps on a timer and returns at once for a zero delay",
			ctx: func(t *testing.T) context.Context {
				t.Helper()

				return t.Context()
			},
		},
		{
			name: "a hook decides",
			ctx: func(t *testing.T) context.Context {
				t.Helper()

				return segseam.With(t.Context(), segseam.Hooks{
					Wait: func(context.Context, time.Duration) error { return errHook },
				})
			},
			wantErr: errHook,
		},
		{
			name: "an inner context keeps the hook of an outer one",
			ctx: func(t *testing.T) context.Context {
				t.Helper()

				outer := segseam.With(t.Context(), segseam.Hooks{
					Wait: func(context.Context, time.Duration) error { return errHook },
				})

				return segseam.With(outer, segseam.Hooks{})
			},
			wantErr: errHook,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := segseam.Wait(tt.ctx(t), 0)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestWith(t *testing.T) {
	t.Parallel()

	outerHooks := func(given chan time.Time, stopped *bool) segseam.Hooks {
		return segseam.Hooks{
			Wait: func(context.Context, time.Duration) error { return errOuter },
			Ticker: func(time.Duration) (<-chan time.Time, func()) {
				return given, func() { *stopped = true }
			},
		}
	}

	tests := []struct {
		wantWaitErr error
		inner       segseam.Hooks
		name        string
		wantStopped bool
	}{
		{name: "an empty inner keeps both outer hooks", wantWaitErr: errOuter, wantStopped: true},
		{
			name: "an inner wait overrides the outer wait and keeps the outer ticker",
			inner: segseam.Hooks{
				Wait: func(context.Context, time.Duration) error { return errInner },
			},
			wantWaitErr: errInner, wantStopped: true,
		},
		{
			name: "an inner ticker overrides the outer ticker and keeps the outer wait",
			inner: segseam.Hooks{
				Ticker: func(time.Duration) (<-chan time.Time, func()) { return nil, func() {} },
			},
			wantWaitErr: errOuter,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			given := make(chan time.Time)
			stopped := false

			ctx := segseam.With(segseam.With(t.Context(), outerHooks(given, &stopped)), tt.inner)

			require.ErrorIs(t, segseam.Wait(ctx, 0), tt.wantWaitErr)

			_, stop := segseam.NewTicker(ctx, time.Second)
			stop()

			assert.Equal(t, tt.wantStopped, stopped)
		})
	}
}

func TestNewTicker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		hook        bool
		wantGiven   bool
		wantStopped bool
	}{
		{name: "a hook gives the ticks and the stop", hook: true, wantGiven: true, wantStopped: true},
		{name: "no hook gives a timer", wantGiven: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			given := make(chan time.Time)
			stopped := false
			ctx := t.Context()

			if tt.hook {
				ctx = segseam.With(ctx, segseam.Hooks{
					Ticker: func(time.Duration) (<-chan time.Time, func()) {
						return given, func() { stopped = true }
					},
				})
			}

			ticks, stop := segseam.NewTicker(ctx, time.Hour)
			stop()

			var want <-chan time.Time = given

			assert.Equal(t, tt.wantGiven, ticks == want)
			assert.NotNil(t, ticks)
			assert.Equal(t, tt.wantStopped, stopped)
		})
	}
}
