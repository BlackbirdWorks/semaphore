package dialtest_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// The keys and the commands that several tests use.
const (
	keyBracketX = "e[x]"
	keySet      = "set"
	keyDash     = "f-g"
	keySlash    = "x/y"
	cmdScan     = "scan"
	cmdAuthTest = "auth"
	cmdRange    = "getrange"
)

func clientOf(t *testing.T, address string, mod func(*redis.Options)) *redis.Client {
	t.Helper()

	opts := &redis.Options{
		Addr: address, DisableIdentity: true, MaxRetries: -1, ContextTimeoutEnabled: true, ReadTimeout: time.Second,
	}
	if mod != nil {
		mod(opts)
	}

	client := redis.NewClient(opts)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Close() })

	return client
}

// scanAll follows the cursor of SCAN to its end.
func scanAll(t *testing.T, client *redis.Client, match string, count int64) []string {
	t.Helper()

	var (
		cursor uint64
		keys   []string
	)

	for range 100 {
		page, next, err := client.Scan(t.Context(), cursor, match, count).Result()
		require.NoError(t, err)

		keys = append(keys, page...)

		if next == 0 {
			return keys
		}

		cursor = next
	}

	require.FailNow(t, "the cursor does not end")

	return nil
}

func TestStub_Keys(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	for _, key := range []string{"a", "ab", "b1", "c*", "d?", keyBracketX, keyDash, keySlash, "z"} {
		stub.Put(key, "v-"+key)
	}

	stub.PutSet(keySet, "m")

	client := clientOf(t, stub.Address(), nil)

	value, err := client.Get(t.Context(), "ab").Result()
	require.NoError(t, err)
	assert.Equal(t, "v-ab", value)

	_, err = client.Get(t.Context(), "nothing").Result()
	require.ErrorIs(t, err, redis.Nil)

	_, err = client.Get(t.Context(), keySet).Result()
	require.ErrorContains(t, err, "WRONGTYPE")

	size, err := client.StrLen(t.Context(), "ab").Result()
	require.NoError(t, err)
	assert.EqualValues(t, len("v-ab"), size)

	size, err = client.StrLen(t.Context(), "nothing").Result()
	require.NoError(t, err)
	assert.Zero(t, size, "a key that is not there has no length")

	_, err = client.StrLen(t.Context(), keySet).Result()
	require.ErrorContains(t, err, "WRONGTYPE")

	part, err := client.GetRange(t.Context(), "ab", 0, 2).Result()
	require.NoError(t, err)
	assert.Equal(t, "v-a", part, "both ends are included")

	part, err = client.GetRange(t.Context(), "ab", 0, 1000).Result()
	require.NoError(t, err)
	assert.Equal(t, "v-ab", part, "an end past the value is the end")

	for _, args := range [][]any{{cmdRange, "ab", "3", "1"}, {cmdRange, "ab", "x", "1"}, {cmdRange, "ab", "9", "10"}} {
		part, err = client.Do(t.Context(), args...).Text()
		require.NoError(t, err)
		assert.Empty(t, part, "%v", args)
	}

	part, err = client.GetRange(t.Context(), "nothing", 0, 9).Result()
	require.NoError(t, err)
	assert.Empty(t, part, "a key that is not there")

	require.Error(t, client.Do(t.Context(), cmdRange, "ab").Err(), "no range")

	_, err = client.GetRange(t.Context(), keySet, 0, 9).Result()
	require.ErrorContains(t, err, "WRONGTYPE")

	for key, want := range map[string]int64{"ab": 1, keySet: 1, "nothing": 0} {
		count, existsErr := client.Exists(t.Context(), key).Result()
		require.NoError(t, existsErr)
		assert.Equal(t, want, count, key)
	}

	stub.Delete("ab")

	_, err = client.Get(t.Context(), "ab").Result()
	require.ErrorIs(t, err, redis.Nil)

	tests := []struct {
		name  string
		match string
		want  []string
	}{
		{
			name:  "everything",
			match: "*",
			want:  []string{"a", "b1", "c*", "d?", keyBracketX, keyDash, keySet, keySlash, "z"},
		},
		{name: "a prefix", match: "x/*", want: []string{keySlash}},
		{name: "a question mark", match: "?", want: []string{"a", "z"}},
		{name: "a set", match: "[ab]*", want: []string{"a", "b1"}},
		{name: "a range", match: "[a-c]*", want: []string{"a", "b1", "c*"}},
		{name: "a key that is a set is listed", match: "s*", want: []string{keySet}},
		{name: "a negated set", match: "[^a-d]*", want: []string{keyBracketX, keyDash, keySet, keySlash, "z"}},
		{name: "an escaped star", match: `c\*`, want: []string{"c*"}},
		{name: "an escaped question mark", match: `d\?`, want: []string{"d?"}},
		{name: "an escaped bracket", match: `e\[x\]`, want: []string{keyBracketX}},
		{name: "an escape in a set", match: `[\-]*`},
		{name: "a dash that ends a set", match: "f[-]g", want: []string{keyDash}},
		{name: "several stars", match: "**z", want: []string{"z"}},
		{name: "no match", match: "q*"},
		{name: "a pattern longer than the key", match: "a?"},
		{name: "a trailing backslash", match: `a\`},
		{name: "a set at the end of the key", match: "a["},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// one key a call, so that the cursor is followed
			assert.ElementsMatch(t, tt.want, scanAll(t, client, tt.match, 1))
			assert.ElementsMatch(t, tt.want, scanAll(t, client, tt.match, 100))
		})
	}

	bad := [][]any{{cmdScan, "x"}, {cmdScan, "-1"}, {cmdScan, "0", "count", "0"}, {cmdScan, "0", "count", "x"}}

	for _, args := range bad {
		require.Error(t, client.Do(t.Context(), args...).Err(), "%v", args)
	}

	// a cursor past the end is the end
	_, next, err := client.Scan(t.Context(), 1000, "*", 10).Result()
	require.NoError(t, err)
	assert.Zero(t, next)
}

func TestStub_Faults(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "1")
	stub.Put("b", "2")

	client := clientOf(t, stub.Address(), nil)

	stub.FailKey("a", "-NOPERM no\r\n")
	require.ErrorContains(t, client.Get(t.Context(), "a").Err(), "NOPERM")
	require.NoError(t, client.Get(t.Context(), "b").Err(), "another key")

	stub.FailKey("a", "")
	require.NoError(t, client.Get(t.Context(), "a").Err())

	stub.FailCommand("get", "-LOADING x\r\n")
	require.ErrorContains(t, client.Get(t.Context(), "b").Err(), "LOADING")

	stub.FailCommand("GET", "")
	require.NoError(t, client.Get(t.Context(), "b").Err())

	require.NoError(t, client.Do(t.Context(), "command").Err(), "a client that asks for the command table does without")

	commands := stub.Commands()
	names := make([]string, 0, len(commands))

	for _, args := range commands {
		names = append(names, args[0])
	}

	assert.Contains(t, names, "get")
	assert.Contains(t, names, "command")
}

func TestStub_Hold(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "value-of-a")

	entered, release := make(chan struct{}, 4), make(chan struct{})

	stub.HoldKey("a", func(ctx context.Context) {
		entered <- struct{}{}

		select {
		case <-ctx.Done():
		case <-release:
		}
	})

	client := clientOf(t, stub.Address(), nil)

	// a read that is released is answered, and the connection goes on with the next command
	got := make(chan string, 1)

	go func() {
		//nolint:errcheck // error ignored; test checks side effects or faults
		value, _ := client.Get(t.Context(), "a").Result()

		got <- value
	}()

	<-entered
	close(release)

	assert.Equal(t, "value-of-a", <-got)
	require.NoError(t, client.Get(t.Context(), "a").Err())

	// a read that the client gives up ends the hold with its context
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	stub.HoldKey("a", func(ctx context.Context) { <-ctx.Done() })

	require.Error(t, client.Get(ctx, "a").Err())

	stub.HoldKey("a", nil)
	require.NoError(t, client.Get(t.Context(), "a").Err())
}

func TestStub_Stall(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "0123456789")

	released := make(chan struct{})

	stub.StallKey("a", func(ctx context.Context) {
		select {
		case <-ctx.Done():
		case <-released:
		}
	})

	client := clientOf(t, stub.Address(), nil)

	// the client gives up in the middle of the answer
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	require.Error(t, client.Get(ctx, "a").Err())

	// released, the answer is whole
	close(released)

	value, err := client.Get(t.Context(), "a").Result()
	require.NoError(t, err)
	assert.Equal(t, "0123456789", value)

	_, err = client.Get(t.Context(), "missing").Result()
	require.ErrorIs(t, err, redis.Nil)

	stub.StallKey("missing", func(context.Context) {})

	_, err = client.Get(t.Context(), "missing").Result()
	require.ErrorIs(t, err, redis.Nil, "a key that is not there has nothing to stall")

	stub.StallKey("a", nil)
	require.NoError(t, client.Get(t.Context(), "a").Err())
}

func TestStub_RequireAuth(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "1")
	stub.RequireAuth("reader", "right")

	tests := []struct {
		name    string
		user    string
		pass    string
		wantErr string
	}{
		{name: "the login", user: "reader", pass: "right"},
		{name: "a wrong password", user: "reader", pass: "wrong", wantErr: "WRONGPASS"},
		{name: "a wrong user", user: "other", pass: "right", wantErr: "WRONGPASS"},
		{name: "no login", wantErr: "NOAUTH"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := clientOf(t, stub.Address(), func(o *redis.Options) { o.Username, o.Password = tt.user, tt.pass })

			err := client.Get(t.Context(), "a").Err()

			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestStub_RequireAuth_Command(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "1")
	stub.RequireAuth("", "pw")

	// the AUTH command, with the password alone (the default user) and with a user

	for _, args := range [][]any{{cmdAuthTest, "pw"}, {cmdAuthTest, "default", "pw"}} {
		client := clientOf(t, stub.Address(), func(o *redis.Options) { o.Protocol = 2 })

		require.NoError(t, client.Do(t.Context(), args...).Err(), "%v", args)
		require.NoError(t, client.Get(t.Context(), "a").Err())
	}

	// a connection that is open keeps its login when the password changes
	client := clientOf(t, stub.Address(), func(o *redis.Options) { o.Password = "pw" })
	require.NoError(t, client.Get(t.Context(), "a").Err())

	stub.RequireAuth("", "changed")
	require.NoError(t, client.Get(t.Context(), "a").Err())
}

func TestCluster(t *testing.T) {
	t.Parallel()

	cluster := dialtest.StartCluster(t, 2)

	assert.Len(t, cluster.Addresses(), 2)
	assert.Len(t, cluster.Nodes(), 2)

	for i := range 20 {
		cluster.Put("key-"+string(rune('a'+i)), "v")
	}

	cluster.Put("{tag}one", "1")
	cluster.Put("{tag}two", "2")
	cluster.Delete("key-a")

	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: cluster.Addresses(), DisableIdentity: true, MaxRetries: -1,
	})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Close() })

	value, err := client.Get(t.Context(), "key-b").Result()
	require.NoError(t, err)
	assert.Equal(t, "v", value)

	_, err = client.Get(t.Context(), "key-a").Result()
	require.ErrorIs(t, err, redis.Nil)

	// a hash tag keeps keys on one node
	for _, key := range []string{"{tag}one", "{tag}two"} {
		require.NoError(t, client.Get(t.Context(), key).Err())
	}

	var total int

	for _, node := range cluster.Nodes() {
		keys, _, scanErr := redis.NewClient(&redis.Options{Addr: node.Address(), DisableIdentity: true}).Scan(
			t.Context(), 0, "*", 100,
		).Result()
		require.NoError(t, scanErr)
		assert.NotEmpty(t, keys, "every node owns keys")

		total += len(keys)
	}

	assert.Equal(t, 21, total)

	// a node that is asked for a key of another node says so
	direct := redis.NewClient(&redis.Options{Addr: cluster.Nodes()[0].Address(), DisableIdentity: true, MaxRetries: -1})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = direct.Close() })

	moved := 0

	for i := range 20 {
		getErr := direct.Get(t.Context(), "key-"+string(rune('a'+i))).Err()
		if getErr != nil && !errors.Is(getErr, redis.Nil) {
			require.ErrorContains(t, getErr, "MOVED")

			moved++
		}
	}

	assert.Positive(t, moved)
}

// A client that pipelines a command behind a held read has not gone: the hold goes on, and the command is read, whole,
// after the answer to the held one.
func TestStub_HoldKeepsAPipelinedCommand(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "value-of-a")

	entered, release, ended := make(chan struct{}, 1), make(chan struct{}), make(chan bool, 1)

	stub.HoldKey("a", func(ctx context.Context) {
		entered <- struct{}{}

		select {
		case <-ctx.Done():
			ended <- true
		case <-release:
			ended <- false
		}
	})

	var dialer net.Dialer

	conn, err := dialer.DialContext(t.Context(), "tcp", stub.Address())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	_, err = io.WriteString(conn, "*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
	require.NoError(t, err)

	<-entered

	// the client sends the next command while it waits, and the release comes after the watcher has read it

	_, err = io.WriteString(conn, pingWire)
	require.NoError(t, err)

	for seen := 0; seen < len(pingWire); {
		seen += <-stub.Pipelined()
	}

	close(release)
	assert.False(t, <-ended, "the hold ended by the release, not by the command that the client sent")

	replies := make([]byte, len("$10\r\nvalue-of-a\r\n+PONG\r\n"))

	_, err = io.ReadFull(conn, replies)
	require.NoError(t, err)
	assert.Equal(t, "$10\r\nvalue-of-a\r\n+PONG\r\n", string(replies))
}

// More commands than any buffer of the stub holds can be pipelined behind a held read: the hold still ends with the
// context when the client closes the connection.
func TestStub_HoldEndsWhenAClientWithManyPipelinedCommandsCloses(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "value-of-a")

	entered, ended := make(chan struct{}, 1), make(chan struct{})

	stub.HoldKey("a", func(ctx context.Context) {
		entered <- struct{}{}

		<-ctx.Done()
		close(ended)
	})

	var dialer net.Dialer

	conn, err := dialer.DialContext(t.Context(), "tcp", stub.Address())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	const pings = 300 // 4,200 bytes: more than the 4,096 of a default buffer

	_, err = io.WriteString(conn, "*2\r\n$3\r\nGET\r\n$1\r\na\r\n"+strings.Repeat("*1\r\n$4\r\nPING\r\n", pings))
	require.NoError(t, err)

	<-entered
	require.NoError(t, conn.Close())

	<-ended
}

// A hold that waits only for its context returns when the stub shuts down, with the client still connected: the
// cleanup of the stub would not return otherwise.
func TestStub_ShutdownEndsAHold(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "value-of-a")

	entered := make(chan struct{}, 1)

	stub.HoldKey("a", func(ctx context.Context) {
		entered <- struct{}{}

		<-ctx.Done()
	})

	var dialer net.Dialer

	conn, err := dialer.DialContext(t.Context(), "tcp", stub.Address())
	require.NoError(t, err)

	// the client stays connected: the cleanup of the stub closes the connection from its side
	_ = conn

	_, err = io.WriteString(conn, "*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
	require.NoError(t, err)

	<-entered
}

func TestStub_FailCommandTimes(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a", "1")

	client := clientOf(t, stub.Address(), nil)

	stub.FailCommandTimes("get", "-LOADING x\r\n", 2)
	require.ErrorContains(t, client.Get(t.Context(), "a").Err(), "LOADING")
	require.ErrorContains(t, client.Get(t.Context(), "a").Err(), "LOADING")

	got, err := client.Get(t.Context(), "a").Result()
	require.NoError(t, err)
	assert.Equal(t, "1", got, "the third read is answered")

	stub.FailCommandTimes("get", "-LOADING x\r\n", 5)
	stub.FailCommand("get", "")
	require.NoError(t, client.Get(t.Context(), "a").Err(), "a cleared fault answers again")
}

// The sorted sets of a flag file: ZADD, ZREM, ZCARD, ZRANGEBYSCORE, TIME and a transaction that runs at EXEC.
func TestStub_SortedSet(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	client := clientOf(t, stub.Address(), func(o *redis.Options) { o.Protocol = 3 })

	ctx := t.Context()

	require.NoError(t, client.ZAdd(ctx, "z", redis.Z{Score: 10, Member: "a"}, redis.Z{Score: 20, Member: "b"}).Err())
	stub.PutMember("z", "c", 30)
	stub.SetTime(5_123)

	card, err := client.ZCard(ctx, "z").Result()
	require.NoError(t, err)
	assert.EqualValues(t, 3, card)

	got, err := client.ZRangeByScoreWithScores(ctx, "z", &redis.ZRangeBy{Min: "(10", Max: "+inf"}).Result()
	require.NoError(t, err)
	assert.Equal(t, []redis.Z{{Score: 20, Member: "b"}, {Score: 30, Member: "c"}}, got)

	members, err := client.Do(ctx, "ZRANGEBYSCORE", "z", "-inf", "20").StringSlice()
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, members)

	now, err := client.Time(ctx).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(5_123), now.UnixMilli())

	cmds, err := client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.ZCard(ctx, "z")
		pipe.Time(ctx)

		return nil
	})
	require.NoError(t, err)
	assert.Len(t, cmds, 2)

	removed, err := client.ZRem(ctx, "z", "a", "x").Result()
	require.NoError(t, err)
	assert.EqualValues(t, 1, removed)

	stub.DropMember("z", "b")
	stub.DropMember("z", "c")
	assert.Equal(t, 0, int(client.Exists(ctx, "z").Val()), "the key goes with its last member")
}

// A plain set at the key of a sorted set is the wrong kind of value for ZCARD and ZRANGEBYSCORE, as for a string.
func TestStub_SortedSet_WrongType(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	client := clientOf(t, stub.Address(), func(o *redis.Options) { o.Protocol = 3 })
	ctx := t.Context()

	stub.PutSet("plain", "a")
	stub.Put("text", "x")

	tests := []struct {
		call func() error
		name string
	}{
		{func() error { return client.ZCard(ctx, "plain").Err() }, "ZCARD of a set"},
		{
			func() error {
				return client.Do(ctx, "ZRANGEBYSCORE", "plain", "-inf", "+inf").Err()
			},
			"ZRANGEBYSCORE of a set",
		},
		{func() error { return client.ZCard(ctx, "text").Err() }, "ZCARD of a string"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.call()
			require.Error(t, err)
			assert.True(t, redis.HasErrorPrefix(err, "WRONGTYPE"))
		})
	}
}
