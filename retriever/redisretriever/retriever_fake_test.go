package redisretriever_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/redisretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// goffPrefix is the prefix of the keys of the tests.
const goffPrefix = "goff:"

// countingDialer counts the connections that the client opens and closes, and the writes it makes.
type countingDialer struct {
	// beforeGet runs once, before the first write that holds a GET command, with the connection it goes to.
	beforeGet              atomic.Pointer[func(net.Conn)]
	opened, closed, writes atomic.Int64
}

type countedConn struct {
	net.Conn

	dialer *countingDialer
	once   atomic.Bool
}

func (d *countingDialer) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	d.opened.Add(1)

	return &countedConn{Conn: conn, dialer: d}, nil
}

func (c *countedConn) Write(payload []byte) (int, error) {
	c.dialer.writes.Add(1)

	if bytes.Contains(bytes.ToUpper(payload), []byte("GET")) {
		hook := c.dialer.beforeGet.Swap(nil)
		if hook != nil {
			(*hook)(c.Conn)
		}
	}

	n, err := c.Conn.Write(payload)
	if err != nil {
		return n, fmt.Errorf("write: %w", err)
	}

	return n, nil
}

func (c *countedConn) Close() error {
	if c.once.CompareAndSwap(false, true) {
		c.dialer.closed.Add(1)
	}

	err := c.Conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

func newStore(t *testing.T) *valkeyfake.Store {
	t.Helper()

	return valkeyfake.Start(t, time.Now)
}

func TestRetriever_InitClosesTheClientOnPingFailure(t *testing.T) {
	t.Parallel()

	store := newStore(t)
	store.InjectPingReply("-ERR no ping for you")

	dialer := &countingDialer{}
	r := &redisretriever.Retriever{Options: &redis.Options{Addr: store.Addr(), Dialer: dialer.dial, Protocol: 2}}

	require.Error(t, r.Init(context.Background(), nil))
	assert.Positive(t, dialer.opened.Load())
	assert.Equal(t, dialer.opened.Load(), dialer.closed.Load(), "every connection of the failed client is closed")
}

func TestRetriever_RetrieveReadsAllKeysInOneRoundTrip(t *testing.T) {
	t.Parallel()

	store := newStore(t)
	ctx := context.Background()

	const flags = 25

	seed := redis.NewClient(&redis.Options{Addr: store.Addr(), Protocol: 2})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = seed.Close() })

	for i := range flags {
		key, value := fmt.Sprintf(goffPrefix+"flag%02d", i), fmt.Sprintf(`{"variations":{"a":%d}}`, i)

		require.NoError(t, seed.Set(ctx, key, value, 0).Err())
	}

	require.NoError(t, seed.Set(ctx, "other:flag", `{"x":1}`, 0).Err())

	dialer := &countingDialer{}
	r := &redisretriever.Retriever{
		Prefix: goffPrefix, Options: &redis.Options{Addr: store.Addr(), Dialer: dialer.dial, Protocol: 2},
	}

	require.NoError(t, r.Init(ctx, nil))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = r.Shutdown(ctx) })

	// the first call may open more connections: measure the second
	_, err := r.Retrieve(ctx)
	require.NoError(t, err)

	writesBefore := dialer.writes.Load()

	got, err := r.Retrieve(ctx)
	require.NoError(t, err)

	var decoded map[string]map[string]map[string]float64

	require.NoError(t, json.Unmarshal(got, &decoded, jsonkit.Lenient()))
	assert.Len(t, decoded, flags, "only the keys of the prefix, named without it")
	assert.InDelta(t, 7, decoded["flag07"]["variations"]["a"], 0)

	// one SCAN per page of the fake (ScanPage keys), then one pipeline for all the GET commands
	pages := (flags + valkeyfake.ScanPage) / valkeyfake.ScanPage
	assert.Equal(t, int64(pages+1), dialer.writes.Load()-writesBefore)
}

// A key that is deleted between the listing and the read is the error that the GET of main gave: the key is named,
// and the cause is redis.Nil.
func TestRetriever_KeyDeletedBetweenListingAndReading(t *testing.T) {
	t.Parallel()

	// the fake has no DEL: the key expires, by the clock of the fake, between the SCAN and the GET
	var offset atomic.Int64

	//idioms:allow wallclock: fake Valkey clock shifts relative to real time
	store := valkeyfake.Start(t, func() time.Time { return time.Now().Add(time.Duration(offset.Load())) })
	ctx := context.Background()
	seed := redis.NewClient(&redis.Options{Addr: store.Addr(), Protocol: 2})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = seed.Close() })
	require.NoError(t, seed.Set(ctx, goffPrefix+"a", `{"x":1}`, 0).Err())
	require.NoError(t, seed.Set(ctx, goffPrefix+"b", `{"x":2}`, time.Minute).Err())

	dialer := &countingDialer{}
	r := &redisretriever.Retriever{
		Prefix: goffPrefix, Options: &redis.Options{Addr: store.Addr(), Dialer: dialer.dial, Protocol: 2},
	}

	require.NoError(t, r.Init(ctx, nil))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = r.Shutdown(ctx) })

	hook := func(net.Conn) { offset.Store(int64(time.Hour)) }
	dialer.beforeGet.Store(&hook)

	_, err := r.Retrieve(ctx)
	require.ErrorIs(t, err, redis.Nil)
	require.ErrorContains(t, err, "error retrieving flag 'goff:b'")

	got, err := r.Retrieve(ctx)
	require.NoError(t, err, "the next call lists the keys again")
	assert.JSONEq(t, `{"a":{"x":1}}`, string(got))
}

// A connection that closes while the pipeline is written is an error of the call, and the client works at the next.
func TestRetriever_ConnectionClosedMidPipeline(t *testing.T) {
	t.Parallel()

	store := newStore(t)
	ctx := context.Background()
	seed := redis.NewClient(&redis.Options{Addr: store.Addr(), Protocol: 2})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = seed.Close() })
	require.NoError(t, seed.Set(ctx, goffPrefix+"a", `{"x":1}`, 0).Err())

	dialer := &countingDialer{}
	r := &redisretriever.Retriever{
		Prefix: goffPrefix,
		Options: &redis.Options{
			Addr: store.Addr(), Dialer: dialer.dial, Protocol: 2, MaxRetries: -1,
		},
	}

	require.NoError(t, r.Init(ctx, nil))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = r.Shutdown(ctx) })

	//nolint:errcheck // best-effort cleanup in test teardown
	hook := func(conn net.Conn) { _ = conn.Close() }
	dialer.beforeGet.Store(&hook)

	_, err := r.Retrieve(ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, "error retrieving flag 'goff:a'")

	got, err := r.Retrieve(ctx)
	require.NoError(t, err, "the client dials a new connection")
	assert.JSONEq(t, `{"a":{"x":1}}`, string(got))
}

func TestRetriever_ShutdownDuringRetrieve(t *testing.T) {
	t.Parallel()

	store := newStore(t)
	ctx := context.Background()
	r := &redisretriever.Retriever{Options: &redis.Options{Addr: store.Addr(), Protocol: 2}}

	require.NoError(t, r.Init(ctx, nil))

	done := make(chan struct{})

	go func() {
		defer close(done)

		for range 50 {
			//nolint:errcheck // test checks concurrency or faults; return error not under test
			_, _ = r.Retrieve(ctx)
		}
	}()

	require.NoError(t, r.Shutdown(ctx))

	<-done
	assert.Equal(t, retriever.RetrieverNotReady, r.Status())
}
