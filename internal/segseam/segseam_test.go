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

var errHook = errors.New("hook")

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

func TestNewTicker(t *testing.T) {
	t.Parallel()

	t.Run("a hook gives the ticks", func(t *testing.T) {
		t.Parallel()

		given := make(chan time.Time)
		stopped := false
		ctx := segseam.With(t.Context(), segseam.Hooks{
			Ticker: func(time.Duration) (<-chan time.Time, func()) {
				return given, func() { stopped = true }
			},
		})

		ticks, stop := segseam.NewTicker(ctx, time.Second)
		stop()

		var want <-chan time.Time = given

		assert.Equal(t, want, ticks)
		assert.True(t, stopped)
	})

	t.Run("no hook gives a timer", func(t *testing.T) {
		t.Parallel()

		ticks, stop := segseam.NewTicker(t.Context(), time.Hour)
		defer stop()

		assert.NotNil(t, ticks)
	})
}
