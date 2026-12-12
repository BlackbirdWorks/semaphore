package valkeystore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	valkeygo "github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
)

const (
	callCounts = "counts"
	callLast   = "last used"
)

// storeOn runs a server that answers the HELLO of a connection and then every read with the raw reply, and returns
// the adapter on a client of it.
func storeOn(t *testing.T, reply, prefix string) *valkeystore.Store {
	t.Helper()

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{respfake.Serve(t, respfake.HelloRESP3, reply)}, DisableCache: true, DisableRetry: true,
		ForceSingleClient: true, DisableAutoPipelining: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	reader, err := valkeystore.New(client, valkeystore.WithKeyPrefix(prefix))
	require.NoError(t, err)

	return reader
}

// calls are the reads of the store.
func calls(t *testing.T) map[string]func(s *valkeystore.Store, keys []string) error {
	t.Helper()

	moment := day(nowDay-1, 9)

	return map[string]func(s *valkeystore.Store, keys []string) error{
		callCounts: func(s *valkeystore.Store, keys []string) error {
			_, err := s.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), keys)

			return failed(err)
		},
		callLast: func(s *valkeystore.Store, keys []string) error {
			_, err := s.LastUsed(t.Context(), "s", keys)

			return failed(err)
		},
	}
}

// An answer that has not the shape of the command is ErrUnexpectedReply, never a panic or a wrong count.
func TestStore_UnexpectedReplies(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		call  string
		reply string
		keys  []string
	}{
		"count that is no number":         {call: callCounts, keys: []string{"f"}, reply: "*1\r\n$3\r\nabc\r\n"},
		"count that is no string":         {call: callCounts, keys: []string{"f"}, reply: "*1\r\n*0\r\n"},
		"counts reply that is no array":   {call: callCounts, keys: []string{"f"}, reply: "+OK\r\n"},
		"counts reply that is nil":        {call: callCounts, keys: []string{"f"}, reply: "_\r\n"},
		"scan of counts with an odd list": {call: callCounts, reply: "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n"},
		"scan of counts with a bad count": {call: callCounts, reply: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nx\r\n"},
		"score that is no number":         {call: callLast, keys: []string{"f"}, reply: "*1\r\n$1\r\nx\r\n"},
		"score that is no string":         {call: callLast, keys: []string{"f"}, reply: "*1\r\n*0\r\n"},
		"scan of last use with odd list":  {call: callLast, reply: "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n"},
		"scan of last use with bad score": {call: callLast, reply: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nx\r\n"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, calls(t)[tt.call](storeOn(t, tt.reply, ""), tt.keys), valkeystore.ErrUnexpectedReply)
		})
	}
}

// A server reply is ErrReplied with its code word; a dropped connection is ErrUnavailable. Neither error text holds an
// address, a key or the prefix.
func TestStore_ReplyClasses(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		reply    string
		wantIs   error
		wantText string
	}{
		"NOPERM": {
			reply:    "-NOPERM no access to 'secretkey'\r\n",
			wantIs:   store.ErrReplied,
			wantText: "replied NOPERM",
		},
		"lowercase text":     {reply: "-oops secretkey\r\n", wantIs: store.ErrReplied, wantText: "replied ERR"},
		"connection dropped": {reply: "", wantIs: store.ErrUnavailable, wantText: "unavailable"},
	}

	for name, tt := range tests {
		for callName, call := range map[string]string{"counts named": callCounts, "last used named": callLast} {
			t.Run(name+"/"+callName, func(t *testing.T) {
				t.Parallel()

				err := calls(t)[call](storeOn(t, tt.reply, "secretprefix"), []string{"secretkey"})
				require.ErrorIs(t, err, tt.wantIs)
				assert.Contains(t, err.Error(), tt.wantText)

				for _, leak := range []string{"127.0.0.1", "secretkey", "secretprefix"} {
					assert.NotContains(t, err.Error(), leak)
				}
			})
		}
	}
}
