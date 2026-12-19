package kvstore_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var errPlanted = errors.New("dial tcp 10.1.2.3:6379: broken")

func TestReduce(t *testing.T) {
	t.Parallel()

	const planted = "usage: store"

	tests := map[string]struct {
		err       error
		wantIs    error
		text      string
		wantText  string
		ended     bool
		expired   bool
		replied   bool
		wantExact bool
	}{
		"no error":      {},
		"context ended": {err: errPlanted, ended: true, wantIs: context.Canceled},
		"canceled by a client with a live context": {
			err: fmt.Errorf("x 10.1.2.3: %w", context.Canceled), wantIs: store.ErrUnavailable, wantExact: true,
		},
		"dial or read timeout with a live context": {
			err:    fmt.Errorf("dial tcp 10.1.2.3:6379: i/o timeout: %w", context.DeadlineExceeded),
			wantIs: store.ErrUnavailable, wantExact: true,
		},
		"deadline of the caller": {err: errPlanted, expired: true, wantIs: context.DeadlineExceeded},
		"unexpected shape": {
			err:    fmt.Errorf("%w: count", store.ErrUnexpectedReply),
			wantIs: store.ErrUnexpectedReply,
		},
		"reply with code": {
			err: errPlanted, replied: true, text: "NOPERM no access to key k", wantIs: store.ErrReplied,
			wantText: "command refused: " + planted + " replied NOPERM",
		},
		"reply without code": {
			err: errPlanted, replied: true, text: "no access", wantIs: store.ErrReplied,
			wantText: "command refused: " + planted + " replied ERR",
		},
		"connection failure": {
			err: errPlanted, wantIs: store.ErrUnavailable, wantText: planted + " unavailable", wantExact: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)

			if tt.ended {
				cancel()
			}

			if tt.expired {
				var stop context.CancelFunc

				ctx, stop = context.WithDeadline(ctx, time.Unix(0, 0))
				t.Cleanup(stop)
			}

			got := kvstore.Reduce(ctx, tt.err, tt.replied, tt.text)

			if tt.wantIs == nil {
				require.NoError(t, got)

				return
			}

			require.ErrorIs(t, got, tt.wantIs)
			assert.NotContains(t, got.Error(), "10.1.2.3")

			if tt.wantText != "" {
				assert.Equal(t, tt.wantText, got.Error())
			}

			if tt.wantExact {
				assert.Equal(t, tt.wantIs, got)
			}
		})
	}
}
