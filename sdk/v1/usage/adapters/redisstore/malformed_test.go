package redisstore_test

import (
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
)

// answerWith runs a server that answers the HELLO of a connection and then every read with the raw reply, and returns
// a client on it.
func answerWith(t *testing.T, reply string) *goredis.Client {
	t.Helper()

	client := goredis.NewClient(&goredis.Options{
		Addr: respfake.Serve(t, respfake.HelloRESP2, reply), Protocol: 2, DisableIdentity: true, MaxRetries: -1,
		ReadTimeout: 2 * time.Second,
	})

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	return client
}

// An answer that has not the shape of the command is ErrUnexpectedReply, never a panic or a wrong count.
func TestStore_UnexpectedReplies(t *testing.T) {
	t.Parallel()

	moment := day(nowDay-1, 9)
	hour := func(s *redisstore.Store, keys []string) error {
		_, err := s.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), keys)

		return failed(err)
	}
	last := func(s *redisstore.Store, keys []string) error {
		_, err := s.LastUsed(t.Context(), "s", keys)

		return failed(err)
	}

	tests := map[string]struct {
		call  func(s *redisstore.Store) error
		reply string
	}{
		"count that is no number": {
			reply: "*1\r\n$3\r\nabc\r\n", call: func(s *redisstore.Store) error { return hour(s, []string{"f"}) },
		},
		"count that is no string": {
			reply: "*1\r\n*0\r\n", call: func(s *redisstore.Store) error { return hour(s, []string{"f"}) },
		},
		// the same two rows as the Valkey adapter has for its nil: a nil where no command can answer one
		"counts reply that is a nil list": {
			reply: "*-1\r\n", call: func(s *redisstore.Store) error { return hour(s, []string{"f"}) },
		},
		"counts reply that is a nil string": {
			reply: "$-1\r\n", call: func(s *redisstore.Store) error { return hour(s, []string{"f"}) },
		},
		"scan of counts with an odd list": {
			reply: "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n", call: func(s *redisstore.Store) error { return hour(s, nil) },
		},
		"scan of counts with a count that is no number": {
			reply: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nx\r\n",
			call:  func(s *redisstore.Store) error { return hour(s, nil) },
		},
		"score that is no number": {
			reply: "*1\r\n$1\r\nx\r\n", call: func(s *redisstore.Store) error { return last(s, []string{"f"}) },
		},
		"score that is no string": {
			reply: "*1\r\n*0\r\n", call: func(s *redisstore.Store) error { return last(s, []string{"f"}) },
		},
		"scan of last use with an odd list": {
			reply: "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n", call: func(s *redisstore.Store) error { return last(s, nil) },
		},
		"scan of last use with a score that is no number": {
			reply: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nx\r\n",
			call:  func(s *redisstore.Store) error { return last(s, nil) },
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			reader, err := redisstore.New(answerWith(t, tt.reply), "")
			require.NoError(t, err)

			require.ErrorIs(t, tt.call(reader), store.ErrUnexpectedReply)
		})
	}
}
