package valkeystore_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// A store that is gone while the caller's context is alive is an unavailable store, not a deadline; a context that is
// over gives its own error.
func TestStore_ContextAgainstOutage(t *testing.T) {
	t.Parallel()

	expired := func(parent context.Context) (context.Context, context.CancelFunc) {
		return context.WithDeadline(parent, time.Unix(0, 0))
	}

	tests := map[string]struct {
		ctx     func(parent context.Context) (context.Context, context.CancelFunc)
		wantIs  error
		wantNot error
	}{
		"live context": {
			ctx: func(parent context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(parent, time.Minute)
			},
			wantIs: store.ErrUnavailable, wantNot: context.DeadlineExceeded,
		},
		"cancelled context": {
			ctx: func(parent context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(parent)
				cancel()

				return ctx, cancel
			},
			wantIs: context.Canceled,
		},
		"expired context": {ctx: expired, wantIs: context.DeadlineExceeded},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			reader, err := valkeystore.New(server.client, "")
			require.NoError(t, err)

			server.store.Close()

			ctx, cancel := tt.ctx(t.Context())
			defer cancel()

			from := day(nowDay-1, 9)

			_, err = reader.Counts(ctx, "s", usage.Hour, from, from.Add(time.Hour), []string{"f"})
			require.ErrorIs(t, err, tt.wantIs)

			if tt.wantNot != nil {
				require.NotErrorIs(t, err, tt.wantNot)
			}

			_, err = reader.LastUsed(ctx, "s", []string{"f"})
			require.ErrorIs(t, err, tt.wantIs)
		})
	}
}
