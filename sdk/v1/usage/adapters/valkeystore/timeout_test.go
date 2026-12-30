package valkeystore_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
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

			// a server that drops the client and keeps its port: a closed fake frees its port, which a server of
			// another test can take before the client connects again
			reader := storeOn(t, "", "")

			ctx, cancel := tt.ctx(t.Context())
			defer cancel()

			from := yesterday(9)

			_, err := reader.Counts(ctx, "s", usage.Hour, from, from.Add(time.Hour), []string{"f"})
			require.ErrorIs(t, err, tt.wantIs)

			if tt.wantNot != nil {
				require.NotErrorIs(t, err, tt.wantNot)
			}

			_, err = reader.LastUsed(ctx, "s", []string{"f"})
			require.ErrorIs(t, err, tt.wantIs)
		})
	}
}

// A server that takes the connection and never answers ends every read at the read timeout, with the deadline error.
func TestStore_ReadTimeout(t *testing.T) {
	t.Parallel()

	from := yesterday(9)
	tests := map[string]func(ctx context.Context, reader *valkeystore.Store) error{
		"a counts read": func(ctx context.Context, reader *valkeystore.Store) error {
			_, err := reader.Counts(ctx, "s", usage.Hour, from, from.Add(time.Hour), []string{"f"})

			return fmt.Errorf("read: %w", err)
		},
		"a last used read": func(ctx context.Context, reader *valkeystore.Store) error {
			_, err := reader.LastUsed(ctx, "s", []string{"f"})

			return fmt.Errorf("read: %w", err)
		},
		"a scan read": func(ctx context.Context, reader *valkeystore.Store) error {
			_, err := reader.Scan(ctx, "s", from, store.Page{})

			return fmt.Errorf("read: %w", err)
		},
	}

	for name, read := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			server.store.Inject(valkeyfake.FaultHang, 0)

			reader, err := valkeystore.New(server.client, valkeystore.WithReadTimeout(50*time.Millisecond))
			require.NoError(t, err)

			guard, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			require.ErrorIs(t, read(guard, reader), context.DeadlineExceeded)
			require.NoError(t, guard.Err(), "the read ended at its own bound, not at the bound of the test")
		})
	}
}
