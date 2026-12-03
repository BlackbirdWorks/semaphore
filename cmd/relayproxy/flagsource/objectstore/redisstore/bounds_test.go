package redisstore_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/dialtest"
)

// roundTrips is a hook of go-redis that counts what the client sends: single commands by name, and pipelines.
type roundTrips struct {
	singles   map[string]int
	pipelines []int
	mu        sync.Mutex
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

// A value over the size limit is read with GETRANGE: the server sends limit+1 bytes at most, and no GET is sent.
func TestRedisStore_Get_OversizedValueIsNotRead(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("big.yaml", strings.Repeat("x", 64<<10))

	store := storeOn(t, stub.Address(), nil, nil)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big.yaml", Limit: 1024})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	assert.Zero(t, commandsOf(stub, "get"), "no unbounded read")
	assert.Equal(t, 1, commandsOf(stub, "getrange"))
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

// The values of a flag file are read in pipelines, never one command for each key: for 2,500 keys three pipelines, and
// no single GET.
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
	assert.Equal(t, []int{1000, 1000, 500}, trips.pipelines)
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

// deadlineOnly is a context that never ends by itself and says it has a deadline: the client takes the deadline for
// its socket, and the socket gives up before the context reports an end.
type deadlineOnly struct{ at time.Time }

func (d deadlineOnly) Deadline() (time.Time, bool) { return d.at, true }
func (deadlineOnly) Done() <-chan struct{}         { return nil }
func (deadlineOnly) Err() error                    { return nil }
func (deadlineOnly) Value(any) any                 { return nil }

// A deadline that has passed is the deadline error of the context, even when the socket was first to see it and the
// context has not reported its end.
func TestRedisStore_Failures_PassedDeadline(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a.yaml", "x: 1\n")
	stub.HoldKey("a.yaml", func(ctx context.Context) { <-ctx.Done() })

	store := storeOn(t, stub.Address(), func(o *redis.UniversalOptions) { o.ReadTimeout = time.Minute }, nil)

	ctx := deadlineOnly{at: time.Now().Add(100 * time.Millisecond)}

	_, err := read(ctx, store, "a.yaml", "")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason, "the same reason as a socket that timed out")
}

// plantedError is an error with a text that no result of the store may carry.
type plantedError string

func (e plantedError) Error() string { return string(e) }

// failingClose is a client that cannot close, with a text that no result may carry.
type failingClose struct {
	*redis.Client

	err error
}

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

			err = store.Close()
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

// swapHook replaces the value of a key with a large one just before the client sends its first pipeline, and counts the
// bytes that the client receives.
type swapHook struct {
	stub     *dialtest.Stub
	key      string
	large    string
	received atomic.Int64
	once     sync.Once
}

// countConn counts the bytes read from a connection.
type countConn struct {
	net.Conn

	count *atomic.Int64
}

func (c countConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.count.Add(int64(n))

	return n, err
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
		h.once.Do(func() { h.stub.Put(h.key, h.large) })

		return next(ctx, cmds)
	}
}

// A value that is replaced by a larger one while the store reads is still bounded: the server sends limit+1 bytes at
// most, so the client never receives more, for a plain key and for a flag of a flag file.
func TestRedisStore_Get_ValueGrowsWhileReading(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, key, grown, large string
	}{
		{name: "a key", key: "a.yaml", grown: "a.yaml", large: strings.Repeat("x", 1<<20)},
		{name: "a flag", key: goffKey, grown: "goff:a", large: `"` + strings.Repeat("x", 1<<20) + `"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put("goff:a", flagOne)
			stub.Put("a.yaml", "x: 1\n")

			hook := &swapHook{stub: stub, key: tt.grown, large: tt.large}

			store := storeOn(t, stub.Address(), nil, func(cfg *redisstore.Config) {
				goffFile(prefixGOFF)(cfg)
				cfg.Client.AddHook(hook)
			})

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, Limit: 1024})
			require.ErrorIs(t, err, objectstore.ErrTooLarge)
			assert.Less(t, hook.received.Load(), int64(8<<10), "no more than limit+1 bytes of the value arrived")
		})
	}
}
