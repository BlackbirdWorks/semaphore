package redisretriever_test

import (
	"context"
	jsonv2 "encoding/json/v2"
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

// countingDialer counts the connections that the client opens and closes, and the writes it makes.
type countingDialer struct {
	opened, closed, writes atomic.Int64
}

func (d *countingDialer) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	d.opened.Add(1)

	return &countedConn{Conn: conn, dialer: d}, nil
}

type countedConn struct {
	net.Conn

	dialer *countingDialer
	once   atomic.Bool
}

func (c *countedConn) Write(p []byte) (int, error) {
	c.dialer.writes.Add(1)

	n, err := c.Conn.Write(p)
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

	t.Cleanup(func() { _ = seed.Close() })

	for i := range flags {
		key, value := fmt.Sprintf("goff:flag%02d", i), fmt.Sprintf(`{"variations":{"a":%d}}`, i)

		require.NoError(t, seed.Set(ctx, key, value, 0).Err())
	}

	require.NoError(t, seed.Set(ctx, "other:flag", `{"x":1}`, 0).Err())

	dialer := &countingDialer{}
	r := &redisretriever.Retriever{
		Prefix: "goff:", Options: &redis.Options{Addr: store.Addr(), Dialer: dialer.dial, Protocol: 2},
	}

	require.NoError(t, r.Init(ctx, nil))
	t.Cleanup(func() { _ = r.Shutdown(ctx) })

	// the first call may open more connections: measure the second
	_, err := r.Retrieve(ctx)
	require.NoError(t, err)

	writesBefore := dialer.writes.Load()

	got, err := r.Retrieve(ctx)
	require.NoError(t, err)

	var decoded map[string]map[string]map[string]float64

	require.NoError(t, jsonv2.Unmarshal(got, &decoded, jsonkit.Lenient()))
	assert.Len(t, decoded, flags, "only the keys of the prefix, named without it")
	assert.InDelta(t, 7, decoded["flag07"]["variations"]["a"], 0)

	// one SCAN per page of the fake (ScanPage keys), then one pipeline for all the GET commands
	pages := (flags + valkeyfake.ScanPage) / valkeyfake.ScanPage
	assert.Equal(t, int64(pages+1), dialer.writes.Load()-writesBefore)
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
			_, _ = r.Retrieve(ctx)
		}
	}()

	require.NoError(t, r.Shutdown(ctx))

	<-done
	assert.Equal(t, retriever.RetrieverNotReady, r.Status())
}
