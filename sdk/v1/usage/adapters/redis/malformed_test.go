package redis_test

import (
	"io"
	"net"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	adapter "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redis"
)

// helloReply answers the HELLO that opens a connection.
const helloReply = "*2\r\n$6\r\nserver\r\n$5\r\nredis\r\n"

// answerWith runs a server that answers the HELLO of a connection and then every read with the raw reply, and returns
// a client on it.
func answerWith(t *testing.T, reply string) goredis.UniversalClient {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			go func() {
				defer func() { _ = conn.Close() }()

				buf := make([]byte, 4096)
				next := helloReply

				for {
					_, readErr := conn.Read(buf)
					if readErr != nil {
						return
					}

					_, writeErr := io.WriteString(conn, next)
					if writeErr != nil {
						return
					}

					next = reply
				}
			}()
		}
	}()

	client := goredis.NewUniversalClient(&goredis.UniversalOptions{
		Addrs: []string{listener.Addr().String()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
		ReadTimeout: 2 * time.Second,
	})

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	return client
}

// An answer that has not the shape of the command is ErrUnexpectedReply, never a panic or a wrong count.
func TestStore_UnexpectedReplies(t *testing.T) {
	t.Parallel()

	moment := day(nowDay-1, 9)
	hour := func(s *adapter.Store, keys []string) error {
		_, err := s.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), keys)

		return failed(err)
	}
	last := func(s *adapter.Store, keys []string) error {
		_, err := s.LastUsed(t.Context(), "s", keys)

		return failed(err)
	}

	tests := map[string]struct {
		call  func(s *adapter.Store) error
		reply string
	}{
		"count that is no number": {
			reply: "*1\r\n$3\r\nabc\r\n", call: func(s *adapter.Store) error { return hour(s, []string{"f"}) },
		},
		"count that is no string": {
			reply: "*1\r\n*0\r\n", call: func(s *adapter.Store) error { return hour(s, []string{"f"}) },
		},
		"scan of counts with an odd list": {
			reply: "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n", call: func(s *adapter.Store) error { return hour(s, nil) },
		},
		"scan of counts with a count that is no number": {
			reply: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nx\r\n", call: func(s *adapter.Store) error { return hour(s, nil) },
		},
		"score that is no number": {
			reply: "*1\r\n$1\r\nx\r\n", call: func(s *adapter.Store) error { return last(s, []string{"f"}) },
		},
		"score that is no string": {
			reply: "*1\r\n*0\r\n", call: func(s *adapter.Store) error { return last(s, []string{"f"}) },
		},
		"scan of last use with an odd list": {
			reply: "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n", call: func(s *adapter.Store) error { return last(s, nil) },
		},
		"scan of last use with a score that is no number": {
			reply: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nx\r\n", call: func(s *adapter.Store) error { return last(s, nil) },
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store, err := adapter.New(answerWith(t, tt.reply), "")
			require.NoError(t, err)

			require.ErrorIs(t, tt.call(store), adapter.ErrUnexpectedReply)
		})
	}
}
