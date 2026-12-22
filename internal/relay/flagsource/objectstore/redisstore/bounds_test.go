package redisstore_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// keyGrow is the key of the tests of values that change while they are read.
const keyGrow = "a.yaml"

// roundTrips is a hook of go-redis that counts what the client sends: single commands by name, and pipelines.
type roundTrips struct {
	singles   map[string]int
	pipelines []int
	mu        sync.Mutex
}

// deadlineOnly is a context that never ends by itself and says it has a deadline: the client takes the deadline for
// its socket, and the socket gives up before the context reports an end.
type deadlineOnly struct{ at time.Time }

// plantedError is an error with a text that no result of the store may carry.
type plantedError string

// failingClose is a client that cannot close, with a text that no result may carry.
type failingClose struct {
	*redis.Client

	err error
}

// swapHook replaces the value of a key with a large one just before the client sends its second pipeline (after the
// lengths were asked, before the values are read), and counts the bytes that the client receives. With no key it only
// counts.
type swapHook struct {
	stub     *dialtest.Stub
	key      string
	large    string
	manyVal  string
	many     []string // keys that all get manyVal at the second pipeline
	received atomic.Int64
	pipes    atomic.Int64
	cur      int64 // the length of the value that grows
	room     int64 // the limit of the read less the other values
	grow     bool
}

// countConn counts the bytes read from a connection.
type countConn struct {
	net.Conn

	count *atomic.Int64
}

func (*roundTrips) DialHook(next redis.DialHook) redis.DialHook { return next }

func (r *roundTrips) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.mu.Lock()
		r.singles[strings.ToLower(cmd.Name())]++
		r.mu.Unlock()

		return next(ctx, cmd)
	}
}

func (r *roundTrips) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		r.mu.Lock()
		r.pipelines = append(r.pipelines, len(cmds))
		r.mu.Unlock()

		return next(ctx, cmds)
	}
}

// counting makes the store count the round trips of its client.
func counting() (*roundTrips, func(*redisstore.Config)) {
	trips := &roundTrips{singles: map[string]int{}}

	return trips, func(cfg *redisstore.Config) { cfg.Client.AddHook(trips) }
}

// commandsOf is the number of commands of the stub with a name.
func commandsOf(stub *dialtest.Stub, name string) int {
	count := 0

	for _, args := range lower(stub.Commands()) {
		if args[0] == name {
			count++
		}
	}

	return count
}

// A value over the size limit is refused by its length: no byte of it is asked for, and no GET is sent.
func TestRedisStore_Get_OversizedValueIsNotRead(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("big.yaml", strings.Repeat("x", 64<<10))

	store := storeOn(t, stub.Address(), nil, nil)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big.yaml", Limit: 1024})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	assert.Zero(t, commandsOf(stub, "get"), "no unbounded read")
	assert.Equal(t, 1, commandsOf(stub, "strlen"))
	assert.Zero(t, commandsOf(stub, "getrange"), "the length refused it: no byte of the value was asked for")
}

// The same for the flags of a flag file.
func TestRedisStore_FlagFile_OversizedValueIsNotRead(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:a", flagOne)
	stub.Put("goff:b", `"`+strings.Repeat("x", 64<<10)+`"`)

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: 1024})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
	assert.Zero(t, commandsOf(stub, "get"), "no unbounded read")
}

// The values of a flag file are read in pipelines, never one command for each key: for 2,500 keys three pipelines of
// lengths and three of values after the one read of the sorted set, and no single GET.
func TestRedisStore_FlagFile_RoundTrips(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	for i := range 2500 {
		stub.Put("goff:f"+pad(i), `{"v":1}`)
	}

	trips, hook := counting()
	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
		goffFile(prefixGOFF)(cfg)
		hook(cfg)
	})

	obj, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Equal(t, 2500, strings.Count(string(obj.Bytes), `"v":1`))

	trips.mu.Lock()
	defer trips.mu.Unlock()

	assert.Zero(t, trips.singles["get"], "no single GET")
	assert.Equal(t, 3, trips.singles["scan"], "the cursor of 2,500 keys with COUNT 1000 needs three rounds")
	assert.Equal(
		t,
		[]int{6, 1000, 1000, 1000, 1000, 500, 500},
		trips.pipelines,
		"the read of the sorted set (MULTI, ZCARD, ZRANGEBYSCORE, TIME, ROLE, EXEC: one pipeline), then the values",
	)
}

// The keys of a document are in order of their names, however many there are and whatever order the server names them
// in.
func TestRedisStore_FlagFile_KeysAreSorted(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	want := make([]string, 0, 60)

	for i := range 60 {
		stub.Put(fmt.Sprintf("goff:f%02d", (i*37)%60), `{"v":1}`)
		want = append(want, fmt.Sprintf(`"f%02d":{"v":1}`, i))
	}

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	obj, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Equal(t, "{"+strings.Join(want, ",")+"}", string(obj.Bytes))
}

// A listing is in order of the keys: the flag files of the connection and the keys of the server are one list.
func TestRedisStore_List_OrderMixesFlagFilesAndKeys(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("d/m.yaml", "x: 1\n")
	stub.Put("goff:a", flagOne)

	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
		cfg.FlagFiles = []redisstore.FlagFile{
			{Key: "d/z.json", Prefix: prefixGOFF},
			{Key: "d/a.json", Prefix: prefixGOFF},
			{Key: "d/q.json", Prefix: prefixGOFF},
		}
	})

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "d/"})
	require.NoError(t, err)

	got := make([]string, 0, len(page.Entries))
	for _, entry := range page.Entries {
		got = append(got, entry.Key) // in the order of the page: keysOf would sort them
	}

	assert.Equal(t, []string{"d/a.json", "d/m.yaml", "d/q.json", "d/z.json"}, got)
}

func (d deadlineOnly) Deadline() (time.Time, bool) { return d.at, true }

func (deadlineOnly) Done() <-chan struct{} { return nil }

func (deadlineOnly) Err() error { return nil }

func (deadlineOnly) Value(any) any { return nil }

// A deadline that has passed is the deadline error of the context, even when the socket was first to see it and the
// context has not reported its end.
func TestRedisStore_Failures_PassedDeadline(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyGrow, "x: 1\n")
	stub.HoldKey(keyGrow, func(ctx context.Context) { <-ctx.Done() })

	store := storeOn(t, stub.Address(), func(o *redis.UniversalOptions) { o.ReadTimeout = time.Minute }, nil)

	//idioms:allow wallclock: matches Go runtime clock used by ctx.Deadline
	ctx := deadlineOnly{at: time.Now().Add(100 * time.Millisecond)}

	_, err := read(ctx, store, keyGrow, "")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason, "the same reason as a socket that timed out")
}

func (e plantedError) Error() string { return string(e) }

func (f failingClose) Close() error { return f.err }

// The close of the client is reported by its class, with no text of the error; a client that is closed already is no
// error.
func TestRedisStore_Close_Failure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err     error
		wantErr error
		name    string
	}{
		{name: "a failure", err: plantedError("PLANTED 127.0.0.1:6379"), wantErr: redisstore.ErrUnavailable},
		{name: "a client that is closed", err: redis.ErrClosed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			client := failingClose{Client: clientOn(stub.Address(), nil), err: tt.err}

			store, err := redisstore.New(&redisstore.Config{Client: client})
			require.NoError(t, err)

			store.CloseIdleConnections()

			err = store.Close(context.Background())
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "PLANTED")
			}

			require.NoError(t, client.Client.Close())
		})
	}
}

func (c countConn) Read(b []byte) (int, error) {
	read, err := c.Conn.Read(b)
	c.count.Add(int64(read))

	if errors.Is(err, io.EOF) {
		return read, io.EOF
	}

	if err != nil {
		return read, fmt.Errorf("read: %w", err)
	}

	return read, nil
}

func (h *swapHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := next(ctx, network, addr)
		if err != nil {
			return nil, err
		}

		return countConn{Conn: conn, count: &h.received}, nil
	}
}

func (*swapHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (h *swapHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 0 && cmds[0].Name() == "multi" {
			return next(ctx, cmds) // the read of the sorted set is no read of values
		}

		pipe := h.pipes.Add(1)

		switch {
		case h.grow && pipe%2 == 0: // longer after each question of its length, by more than its share of what is left
			h.cur += (h.room-h.cur)/2 + 1
			h.stub.Put(h.key, `"`+strings.Repeat("y", int(h.cur)-2)+`"`)
		case pipe == 2 && len(h.many) > 0:
			for _, key := range h.many {
				h.stub.Put(key, h.manyVal)
			}
		case !h.grow && pipe == 2 && h.key != "":
			h.stub.Put(h.key, h.large)
		}

		return next(ctx, cmds)
	}
}

// A value that is replaced by a larger one between the question of its length and its read is cut by the server at its
// planned length plus one byte: the client never receives more, for a plain key and for a flag of a flag file. The
// lengths are asked again, and the larger value is then refused by its length.
func TestRedisStore_Get_ValueGrowsWhileReading(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, key, grown, large string
	}{
		{name: "a key", key: keyGrow, grown: keyGrow, large: strings.Repeat("x", 1<<20)},
		{name: "a flag", key: goffKey, grown: "goff:a", large: `"` + strings.Repeat("x", 1<<20) + `"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put("goff:a", flagOne)
			stub.Put(keyGrow, "x: 1\n")

			hook := &swapHook{stub: stub, key: tt.grown, large: tt.large}

			store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
				goffFile(prefixGOFF)(cfg)
				cfg.Client.AddHook(hook)
			})

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, Limit: 1024})
			require.ErrorIs(t, err, objectstore.ErrTooLarge, "the lengths are asked again, and the value is too large")
			assert.Less(t, hook.received.Load(), int64(8<<10), "no more than the planned length plus one byte arrived")
		})
	}
}

// The lengths of a flag file that together pass the limit end the read before any value is asked for: 1,000 values of
// half the limit are one short answer of lengths, not 500 times the limit.
func TestRedisStore_FlagFile_TotalOverLimitIsNotRead(t *testing.T) {
	t.Parallel()

	const bound = 64 << 10

	stub := dialtest.StartStub(t, nil, nil)
	half := `"` + strings.Repeat("x", bound/2-2) + `"`

	for i := range 1000 {
		stub.Put("goff:f"+pad(i), half)
	}

	hook := &swapHook{}

	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
		goffFile(prefixGOFF)(cfg)
		cfg.Client.AddHook(hook)
	})

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: bound})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	assert.Zero(t, commandsOf(stub, "getrange"), "no value was asked for")
	assert.Less(t, hook.received.Load(), int64(2*bound), "the bytes received stay within a small multiple of the limit")
}

// The limit is for the whole flag file, not for a batch: the running total of the lengths stops the read in the batch
// that passes it.
func TestRedisStore_FlagFile_BatchesShareTheLimit(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	for i := range 1500 {
		stub.Put("goff:f"+pad(i), `{"v":1}`)
	}

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	// 1,500 flags of 7 bytes are over 10,000 bytes in all: the second batch passes the limit of the first
	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: 8000})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	assert.Equal(t, 1000, commandsOf(stub, "getrange"), "only the first batch of 1,000 was read")
}

// A value of a flag file that grows after each question of its length, by more than its share of the room that the
// lengths left, is read again a few times, then fails with a retryable error: every attempt receives its planned bytes
// and its share at most, so the bytes stay within the limit for each attempt.
func TestRedisStore_FlagFile_ValueKeepsGrowing(t *testing.T) {
	t.Parallel()

	const bound = 1000

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:a", `"`+strings.Repeat("y", 18)+`"`) // 20 bytes
	stub.Put("goff:b", `{"v":1}`)                       // 7 bytes

	hook := &swapHook{stub: stub, key: "goff:a", grow: true, cur: 20, room: bound - 7}
	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
		goffFile(prefixGOFF)(cfg)
		cfg.Client.AddHook(hook)
	})

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: bound})
	require.ErrorIs(t, err, redisstore.ErrChanged)

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.True(t, fetch.Retryable)
	assert.Less(t, hook.received.Load(), int64(4*bound+(8<<10)), "four attempts, each within the limit")
}

// A single value that grows past the limit while it is read is refused by its size, and no more than the limit arrives.
func TestRedisStore_Get_ValueGrowsPastTheLimit(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyGrow, "x: 1\n")

	hook := &swapHook{stub: stub, key: keyGrow, large: strings.Repeat("x", 1<<20)}
	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) { cfg.Client.AddHook(hook) })

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyGrow, Limit: 1024})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
	assert.Less(t, hook.received.Load(), int64(4<<10))
}

// A single value that grows within the limit while it is read is read whole.
func TestRedisStore_Get_ValueGrowsWithinTheLimit(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyGrow, "x: 1\n")

	larger := strings.Repeat("x", 600)
	hook := &swapHook{stub: stub, key: keyGrow, large: larger}
	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) { cfg.Client.AddHook(hook) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyGrow, Limit: 1024})
	require.NoError(t, err)
	assert.Equal(t, larger, string(obj.Bytes))
}

// The bytes that a batch took, not the bytes that it planned, are charged to the next batch: values that grew inside
// their share in the first batch leave no room for the second.
func TestRedisStore_FlagFile_GrownBytesAreCharged(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	keys := make([]string, 0, 1000)

	for i := range 1001 {
		key := "goff:f" + pad(i)
		stub.Put(key, `{}`) // two bytes

		if i < 1000 {
			keys = append(keys, key)
		}
	}

	// the first batch plans 2,000 bytes of 20,000: each key may take 18 more, and all 1,000 grow by 18 bytes
	hook := &swapHook{stub: stub, many: keys, manyVal: "{" + strings.Repeat(" ", 18) + "}"}
	store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
		goffFile(prefixGOFF)(cfg)
		cfg.Client.AddHook(hook)
	})

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: 20000})
	require.ErrorIs(t, err, objectstore.ErrTooLarge, "20,000 bytes were taken: the 1,001st key has no room")
}
