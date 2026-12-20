package redisadmin_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
)

// errPlainText has the text of a refusal by the ACL, but it is no reply of the store.
var errPlainText = errors.New("NOPERM this user has no permissions to run the 'hset' command")

// replyError is a reply error of the store: the interface that go-redis uses to tell them from network errors.
type replyError struct{ msg string }

func (e replyError) Error() string { return e.msg }
func (replyError) RedisError()     {}

// TestStoreErr: the class is read from the typed reply error of go-redis, through any wrap, and an error that is no
// reply has no class even when its text looks like one.
func TestStoreErr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err       error
		wantClass error
		name      string
		wantNot   bool
	}{
		{
			name: "refused command", err: replyError{"NOPERM this user has no permissions to run the 'hset' command"},
			wantClass: segmentadmin.ErrNoPermission,
		},
		{
			name: "refused command, wrapped", wantClass: segmentadmin.ErrNoPermission,
			err: fmt.Errorf("step: %w", replyError{"NOPERM this user has no permissions to run the 'hset' command"}),
		},
		{
			name: "refused command inside a script", wantClass: segmentadmin.ErrNoPermission,
			err: replyError{"ERR ACL failure in script: User x has no permissions to run the 'hget' command"},
		},
		{
			name: "read-only endpoint", wantClass: segmentadmin.ErrReadOnly,
			err: replyError{"READONLY You can't write against a read only replica"},
		},
		{
			name: "key of another type", wantClass: segmentadmin.ErrWrongType,
			err: replyError{"WRONGTYPE Operation against a key holding the wrong kind of value"},
		},
		{name: "other reply", err: replyError{"ERR syntax error"}, wantClass: segmentadmin.ErrStore, wantNot: true},
		{
			name: "text of a reply in an error that is none", wantClass: segmentadmin.ErrStore, wantNot: true,
			err: errPlainText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := segmentadmin.StoreErr("EVAL", tt.err, redisadmin.ReplyText(tt.err))

			require.ErrorIs(t, err, segmentadmin.ErrStore)
			require.ErrorIs(t, err, tt.wantClass)

			if tt.wantNot {
				require.NotErrorIs(t, err, segmentadmin.ErrNoPermission)
				require.NotErrorIs(t, err, segmentadmin.ErrReadOnly)
				require.NotErrorIs(t, err, segmentadmin.ErrWrongType)
			}
		})
	}
}
