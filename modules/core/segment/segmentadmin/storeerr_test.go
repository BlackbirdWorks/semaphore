package segmentadmin_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

var (
	errReplyNoPerm    = errors.New("NOPERM this user has no permissions to run the 'hset' command")
	errReplyInScript  = errors.New("ERR ACL failure in script: User x has no permissions to run the 'hget' command")
	errReplyReadOnly  = errors.New("READONLY You can't write against a read only replica")
	errReplyWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	errReplyOther     = errors.New("ERR syntax error")
)

// TestStoreErr: every reply is a store error; the reply of a refusal by the ACL, of a key of another type and of a
// read-only endpoint also have their own class, and no other reply has one.
func TestStoreErr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reply        error
		wantClass    error
		wantNotClass error
		name         string
		noReply      bool
	}{
		{
			name: "refused command", reply: errReplyNoPerm,
			wantClass: segmentadmin.ErrNoPermission, wantNotClass: segmentadmin.ErrReadOnly,
		},
		{
			name:      "refused command inside a script",
			reply:     errReplyInScript,
			wantClass: segmentadmin.ErrNoPermission, wantNotClass: segmentadmin.ErrReadOnly,
		},
		{
			name: "read-only endpoint", reply: errReplyReadOnly,
			wantClass: segmentadmin.ErrReadOnly, wantNotClass: segmentadmin.ErrNoPermission,
		},
		{
			name: "key of another type", reply: errReplyWrongType,
			wantClass: segmentadmin.ErrWrongType, wantNotClass: segmentadmin.ErrNoPermission,
		},
		{
			name: "other reply", reply: errReplyOther,
			wantClass: segmentadmin.ErrStore, wantNotClass: segmentadmin.ErrNoPermission,
		},
		{
			name: "no reply given: no class, whatever the text", reply: errReplyNoPerm, noReply: true,
			wantClass: segmentadmin.ErrStore, wantNotClass: segmentadmin.ErrNoPermission,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reply := tt.reply.Error()
			if tt.noReply {
				reply = ""
			}

			err := segmentadmin.StoreErr("EVAL", tt.reply, reply)

			require.ErrorIs(t, err, segmentadmin.ErrStore)
			require.ErrorIs(t, err, tt.wantClass)
			require.NotErrorIs(t, err, tt.wantNotClass)
			require.ErrorContains(t, err, tt.reply.Error(), "the text of the server stays")
		})
	}
}
