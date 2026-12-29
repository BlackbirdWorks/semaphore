package redisstore_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// seeder writes what the exporter writes: hour and day buckets, and the last use with GT.
type seeder struct {
	tb     testing.TB
	client redis.UniversalClient
	keys   layout.Layout
}

// fakeServer is a fake server and a client of it.
type fakeServer struct {
	store  *valkeyfake.Store
	client redis.UniversalClient
}

func (s seeder) Add(flag usage.Flag, moment time.Time, count int64) {
	s.tb.Helper()

	pipe := s.client.Pipeline()
	pipe.HIncrBy(s.tb.Context(), s.keys.HourBucket(flag.FlagSet, moment).Key, flag.Key, count)
	pipe.HIncrBy(s.tb.Context(), s.keys.DayBucket(flag.FlagSet, moment).Key, flag.Key, count)
	pipe.ZAddGT(
		s.tb.Context(),
		s.keys.LastKey(flag.FlagSet),
		redis.Z{Score: float64(moment.Unix()), Member: flag.Key},
	)

	_, err := pipe.Exec(s.tb.Context())
	require.NoError(s.tb, err)
}

// failed passes the error of a call under test on, wrapped, so that a table of calls can return it.
func failed(err error) error {
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	return nil
}

// refuseDial fails as a dial of a port that nothing listens on does, without using a port.
func refuseDial(_ context.Context, network, address string) (net.Conn, error) {
	addr, err := net.ResolveTCPAddr(network, address)
	if err != nil {
		return nil, fmt.Errorf("resolve: %w", err)
	}

	return nil, &net.OpError{Op: "dial", Net: network, Addr: addr, Err: syscall.ECONNREFUSED}
}

func newFake(t *testing.T) fakeServer {
	t.Helper()

	fake := valkeyfake.Start(t, now)
	client := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs: []string{fake.Addr()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
	})

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	return fakeServer{store: fake, client: client}
}

func newStore(t *testing.T) (*redisstore.Store, seeder) {
	t.Helper()

	client := newFake(t).client

	reader, err := redisstore.New(client)
	require.NoError(t, err)

	keys, err := layout.New("")
	require.NoError(t, err)

	return reader, seeder{tb: t, client: client, keys: keys}
}

func TestStore_Contract(t *testing.T) {
	t.Parallel()

	usagetest.RunStoreContract(t, func(t *testing.T) (usage.Store, usagetest.Seeder) {
		t.Helper()

		reader, seed := newStore(t)

		return reader, seed
	})
}

func TestNew_Refuses(t *testing.T) {
	t.Parallel()

	client := newFake(t).client

	_, err := redisstore.New(nil)
	require.ErrorIs(t, err, redisstore.ErrNilClient)

	_, err = redisstore.New(client, redisstore.WithKeyPrefix("a{b"))
	require.ErrorIs(t, err, layout.ErrInvalidKeyPrefix)
}

func TestStore_Prefix(t *testing.T) {
	t.Parallel()

	client := newFake(t).client
	moment := day(nowDay-1, 9)

	keys, err := layout.New("other:prefix")
	require.NoError(t, err)

	seeder{tb: t, client: client, keys: keys}.Add(usage.Flag{FlagSet: "s", Key: "f"}, moment, 4)

	defaults, err := layout.New(redisstore.DefaultKeyPrefix)
	require.NoError(t, err)

	seeder{tb: t, client: client, keys: defaults}.Add(usage.Flag{FlagSet: "s", Key: "d"}, moment, 6)

	for _, prefix := range []string{"", redisstore.DefaultKeyPrefix} {
		reader, newErr := redisstore.New(client, redisstore.WithKeyPrefix(prefix))
		require.NoError(t, newErr)

		got, countErr := reader.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), []string{"d"})
		require.NoError(t, countErr)
		assert.Equal(t, int64(6), got[0].Buckets[0].Count, "the default prefix, given as %q", prefix)
	}

	prefixes := map[string]int64{"other:prefix": 4, "": 0}
	for prefix, want := range prefixes {
		reader, newErr := redisstore.New(client, redisstore.WithKeyPrefix(prefix))
		require.NoError(t, newErr)

		got, countErr := reader.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), []string{"f"})
		require.NoError(t, countErr)
		assert.Equal(t, want, got[0].Buckets[0].Count, "prefix %q", prefix)
	}
}

func TestStore_BadResolution(t *testing.T) {
	t.Parallel()

	reader, _ := newStore(t)
	moment := day(nowDay-1, 9)

	_, err := reader.Counts(t.Context(), "s", usage.Granularity(9), moment, moment.Add(time.Hour), nil)
	require.ErrorIs(t, err, store.ErrInvalidGranularity)
}

func TestStore_Big(t *testing.T) {
	t.Parallel()

	reader, seed := newStore(t)
	moment := day(nowDay-1, 0)

	// more flags than one HMGET chunk and more buckets than one scan window
	const flags = 1100

	keys := make([]string, flags)
	for i := range flags {
		keys[i] = "flag-" + strconv.Itoa(1000+i)
		seed.Add(usage.Flag{FlagSet: "big", Key: keys[i]}, moment.Add(time.Duration(i%40)*time.Hour), 1)
	}

	named, err := reader.Counts(t.Context(), "big", usage.Hour, moment, moment.Add(40*time.Hour), keys)
	require.NoError(t, err)
	require.Len(t, named, flags)

	whole, err := reader.Counts(t.Context(), "big", usage.Hour, moment, moment.Add(40*time.Hour), nil)
	require.NoError(t, err)
	assert.Equal(t, named, whole, "the named and whole-set reads agree")

	last, err := reader.LastUsed(t.Context(), "big", keys)
	require.NoError(t, err)
	require.Len(t, last, flags)

	all, err := reader.LastUsed(t.Context(), "big", nil)
	require.NoError(t, err)
	assert.Len(t, all, flags)
}

// storeCalls is one call of every method of the store, each with the error it returns.
func storeCalls(ctx context.Context) map[string]func(reader usage.Store) error {
	moment := day(nowDay-1, 9)
	dayStart := moment.Truncate(24 * time.Hour)

	return map[string]func(reader usage.Store) error{
		"counts named": func(s usage.Store) error {
			_, err := s.Counts(ctx, "s", usage.Hour, moment, moment.Add(time.Hour), []string{"f"})

			return failed(err)
		},
		"counts whole": func(s usage.Store) error {
			_, err := s.Counts(ctx, "s", usage.Day, dayStart, dayStart.Add(24*time.Hour), nil)

			return failed(err)
		},
		"last named": func(s usage.Store) error {
			_, err := s.LastUsed(ctx, "s", []string{"f"})

			return failed(err)
		},
		"last whole": func(s usage.Store) error {
			_, err := s.LastUsed(ctx, "s", nil)

			return failed(err)
		},
		"scan": func(s usage.Store) error {
			_, err := s.Scan(ctx, "s", moment, usage.Page{})

			return failed(err)
		},
		"scan after cursor": func(s usage.Store) error {
			cursor := usagetestCursor()
			_, err := s.Scan(ctx, "s", moment, usage.Page{Cursor: cursor})

			return failed(err)
		},
	}
}

func TestStore_ServerErrors(t *testing.T) {
	t.Parallel()

	secretKey := testsecret.Decode("dGhlLXNlY3JldC1rZXk=")

	replies := map[string]struct {
		text string
		code string
	}{
		"refused by the ACL": {
			text: "NOPERM this user has no permissions to access the '" + secretKey + "' key", code: "NOPERM",
		},
		"wrong type": {
			text: "WRONGTYPE Operation against a key holding the wrong kind of value",
			code: "WRONGTYPE",
		},
		"moved to another host": {text: "MOVED 3999 10.9.8.7:6381", code: "MOVED"},
	}

	for replyName, reply := range replies {
		for callName, call := range storeCalls(context.Background()) {
			t.Run(replyName+"/"+callName, func(t *testing.T) {
				t.Parallel()

				server := newFake(t)
				reader, err := redisstore.New(server.client, redisstore.WithKeyPrefix(secretKey))
				require.NoError(t, err)

				server.store.InjectReply(reply.text, 0)

				err = call(reader)
				require.ErrorIs(t, err, store.ErrReplied)
				assert.Contains(t, err.Error(), reply.code)
				assert.NotContains(t, err.Error(), secretKey, "no key name in the error")
				assert.NotContains(t, err.Error(), "10.9.8.7", "no address in the error")
			})
		}
	}
}

func TestStore_ConnectionErrors(t *testing.T) {
	t.Parallel()

	for name, call := range storeCalls(context.Background()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// every dial is refused by the dialer of the client: a port that a closed server freed can be taken again
			// by a server of another test, which would answer the call
			addr := "127.0.0.1:6379"
			client := redis.NewUniversalClient(&redis.UniversalOptions{
				Addrs: []string{addr}, Protocol: 2, DisableIdentity: true, MaxRetries: -1, DialerRetries: 1,
				Dialer: refuseDial,
			})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			reader, err := redisstore.New(client)
			require.NoError(t, err)

			err = call(reader)
			require.ErrorIs(t, err, store.ErrUnavailable)
			assert.NotContains(t, err.Error(), addr, "no address in the error")
		})
	}
}

func TestStore_CancelledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for name, call := range storeCalls(ctx) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			reader, _ := newStore(t)
			require.ErrorIs(t, call(reader), context.Canceled)
		})
	}
}

func TestStore_Faults(t *testing.T) {
	t.Parallel()

	for name, call := range storeCalls(context.Background()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			reader, err := redisstore.New(server.client)
			require.NoError(t, err)

			server.store.Inject(valkeyfake.FaultError, 0)
			require.Error(t, call(reader))
		})
	}
}

// A reply without a code word is reported as ERR.
func TestStore_ReplyWithoutCode(t *testing.T) {
	t.Parallel()

	server := newFake(t)
	reader, err := redisstore.New(server.client)
	require.NoError(t, err)

	server.store.InjectReply("", 0)

	_, err = reader.LastUsed(t.Context(), "s", []string{"f"})
	require.ErrorIs(t, err, store.ErrReplied)
	assert.Contains(t, err.Error(), "ERR")
}

// A server that never answers ends with the deadline of the context, not with a class of the connection.
func TestStore_DeadlinePassesThrough(t *testing.T) {
	t.Parallel()

	const bound = 100 * time.Millisecond

	for name := range storeCalls(context.Background()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			client := redis.NewUniversalClient(&redis.UniversalOptions{
				Addrs: []string{server.store.Addr()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
				ContextTimeoutEnabled: true,
			})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			reader, err := redisstore.New(client)
			require.NoError(t, err)

			server.store.Inject(valkeyfake.FaultHang, 0)

			ctx, cancel := context.WithTimeout(t.Context(), bound)
			defer cancel()

			err = storeCalls(ctx)[name](reader)
			if !errors.Is(err, context.DeadlineExceeded) {
				// a failure-only dump: what the server received, in order, and how the call ended
				t.Logf("call ended with %v, context: %v; the server logged %q", err, ctx.Err(), server.store.Commands())
			}

			require.ErrorIs(t, err, context.DeadlineExceeded, "%s of a server that hangs", name)
		})
	}
}
