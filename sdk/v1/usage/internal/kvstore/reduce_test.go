package kvstore_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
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
		replied   bool
		wantExact bool
	}{
		"no error":      {},
		"context ended": {err: errPlanted, ended: true, wantIs: context.Canceled},
		"canceled": {
			err: fmt.Errorf("x 10.1.2.3: %w", context.Canceled), wantIs: context.Canceled, wantExact: true,
		},
		"deadline": {
			err: fmt.Errorf(
				"x 10.1.2.3: %w",
				context.DeadlineExceeded,
			),
			wantIs:    context.DeadlineExceeded,
			wantExact: true,
		},
		"unexpected shape": {
			err:    fmt.Errorf("%w: count", kvstore.ErrUnexpectedReply),
			wantIs: kvstore.ErrUnexpectedReply,
		},
		"reply with code": {
			err: errPlanted, replied: true, text: "NOPERM no access to key k", wantIs: kvstore.ErrReplied,
			wantText: planted + " replied NOPERM",
		},
		"reply without code": {
			err: errPlanted, replied: true, text: "no access", wantIs: kvstore.ErrReplied,
			wantText: planted + " replied ERR",
		},
		"connection failure": {
			err: errPlanted, wantIs: kvstore.ErrUnavailable, wantText: planted + " unavailable", wantExact: true,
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
