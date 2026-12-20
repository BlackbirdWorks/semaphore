package valkeyadmin_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

// unlockScriptStart is the first line of the unlock script: the stub refuses the script that starts with it, as a
// server does to a user whose ACL lacks a command that the script calls.
const unlockScriptStart = "\nlocal removed = 0"

// TestReplyText: the text of a real error reply of the server is found in the error of the store, wrapped or not, and
// an error that is no reply (a call on a canceled context) gives "" and so no class.
func TestReplyText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantClass error
		fail      func(ctx context.Context, t *testing.T, store *admintest.Subject, srv *admintest.Stub) error
		name      string
		wantText  string
	}{
		{
			name: "refused by the ACL", wantText: "NOPERM", wantClass: segmentadmin.ErrNoPermission,
			fail: func(ctx context.Context, _ *testing.T, store *admintest.Subject, srv *admintest.Stub) error {
				srv.DenyScript(unlockScriptStart, "del")

				return store.Unlock(ctx, "lock:{s}", "last:{s}", "committed:{s}", "token")
			},
		},
		{
			name: "key of another type", wantText: "WRONGTYPE", wantClass: segmentadmin.ErrWrongType,
			fail: func(ctx context.Context, t *testing.T, store *admintest.Subject, _ *admintest.Stub) error {
				require.NoError(t, store.SetValue(ctx, "k:{s}", "a string"))

				_, _, err := store.Fields(ctx, "k:{s}")

				return fmt.Errorf("fields: %w", err)
			},
		},
		{
			name: "no reply: the call never reached the server",
			fail: func(ctx context.Context, _ *testing.T, store *admintest.Subject, _ *admintest.Stub) error {
				canceled, cancel := context.WithCancel(ctx)
				cancel()

				return store.Ping(canceled)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			store := srv.Subject(maker()(t, srv.Addr()))
			t.Cleanup(store.Close)

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			err := tt.fail(ctx, t, store, srv)
			require.ErrorIs(t, err, segmentadmin.ErrStore)

			text := valkeyadmin.ReplyText(err)
			if tt.wantText == "" {
				assert.Empty(t, text)
				require.NotErrorIs(t, err, segmentadmin.ErrNoPermission)
				require.NotErrorIs(t, err, segmentadmin.ErrWrongType)

				return
			}

			assert.Contains(t, text, tt.wantText)
			require.ErrorIs(t, err, tt.wantClass)
		})
	}
}
