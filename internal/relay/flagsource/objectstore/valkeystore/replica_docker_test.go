//go:build docker

package valkeystore_test

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// forwarder is a TCP forwarder whose target changes between two passes without the client noticing: the connections of
// the client stay open, the upstream of each is replaced. It stands for a relay whose reads are routed to another node.
type forwarder struct {
	listener net.Listener
	target   string
	conns    []net.Conn
	mu       sync.Mutex
	wg       sync.WaitGroup
}

func startForwarder(tb testing.TB, target string) *forwarder {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	fwd := &forwarder{listener: listener, target: target}

	fwd.wg.Add(1)

	go fwd.accept()

	tb.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		fwd.mu.Lock()
		for _, conn := range fwd.conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
		fwd.mu.Unlock()

		fwd.wg.Wait()
	})

	return fwd
}

func (f *forwarder) accept() {
	defer f.wg.Done()

	for {
		conn, err := f.listener.Accept()
		if err != nil {
			return
		}

		f.mu.Lock()
		f.conns = append(f.conns, conn)
		f.mu.Unlock()

		f.wg.Add(1)

		go f.serve(conn)
	}
}

// serve copies the client to the current upstream of the connection, and every upstream back to the client.
func (f *forwarder) serve(client net.Conn) {
	defer f.wg.Done()

	buf := make([]byte, 64<<10)

	var (
		upstream net.Conn
		target   string
	)

	for {
		size, err := client.Read(buf)
		if err != nil {
			if upstream != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = upstream.Close()
			}

			return
		}

		f.mu.Lock()
		want := f.target
		f.mu.Unlock()

		if upstream == nil || want != target {
			if upstream != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = upstream.Close()
			}

			upstream, err = (&net.Dialer{}).DialContext(context.Background(), "tcp", want)
			if err != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = client.Close()

				return
			}

			target = want

			f.wg.Add(1)

			go func(from net.Conn) {
				defer f.wg.Done()

				//nolint:errcheck // best-effort proxy copy in test helper
				_, _ = io.Copy(client, from)
			}(upstream)
		}

		_, err = upstream.Write(buf[:size])
		if err != nil {
			return
		}
	}
}

func (f *forwarder) route(target string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.target = target
}

// A replica that is behind the primary must never take a flag back: the relay reads the replica (S1), the primary (S2,
// a flag more), the replica that is cut off from its primary (S1 again, still a replica by its role), and the replica
// again once it has caught up. A flag deleted on the primary is gone at the next pass that reads the primary, with no
// grace.
func TestDocker_ValkeyStore_ReplicaLagNeverTakesFlagsBack(t *testing.T) {
	t.Parallel()

	primary, replica := segmenttest.StartReplicaPair(t)
	admin := adminOn(t, primary)
	onReplica := adminOn(t, replica)

	for _, name := range []string{"one", "two"} {
		require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, name, flagOne))
	}

	primary.AwaitReplica(t, replica)

	fwd := startForwarder(t, replica.Addrs[0])
	fwdServer := &segmenttest.Server{Addrs: []string{fwd.listener.Addr().String()}}
	store := realStore(t, fwdServer, func(cfg *valkeystore.Config) {
		cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
	})

	flags := func(names ...string) string {
		parts := make([]string, 0, len(names))
		for _, name := range names {
			parts = append(parts, `"`+name+`":`+flagOne)
		}

		return "{" + strings.Join(parts, ",") + "}"
	}

	first, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, flags("one", "two"), string(first.Bytes), "the replica holds S1")

	// the replica is cut off (it stays a replica by its role and keeps S1); the primary takes a new flag
	require.NoError(t, onReplica.Do(t.Context(),
		onReplica.B().Arbitrary("REPLICAOF").Args("127.0.0.1", "1").Build()).Error())
	require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, "three", flagOne))

	fwd.route(primary.Addrs[0])

	second, err := read(t.Context(), store, goffKey, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, flags("one", "two", "three"), string(second.Bytes), "the primary holds S2")

	fwd.route(replica.Addrs[0])

	_, err = read(t.Context(), store, goffKey, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the stale replica takes nothing back")

	stats := store.Stats()
	require.Len(t, stats, 1)
	assert.True(t, stats[0].Stats.Lagging)
	assert.Positive(t, stats[0].Stats.StaleFullReads)

	// the replica is attached again and catches up
	require.NoError(t, onReplica.Do(t.Context(),
		onReplica.B().Arbitrary("REPLICAOF").Args("127.0.0.1", "6379").Build()).Error())
	primary.AwaitReplica(t, replica)

	_, err = read(t.Context(), store, goffKey, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the caught-up replica holds S2")
	assert.False(t, store.Stats()[0].Stats.Lagging, "the episode is over")

	// the newest flag is deleted on the primary and read from the primary: gone at the next pass
	fwd.route(primary.Addrs[0])
	require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, "three", ""))

	third, err := read(t.Context(), store, goffKey, second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, flags("one", "two"), string(third.Bytes), "a primary read is authoritative at once")
}

// A flag the relay removed after a read from the primary stays gone when the next read is answered by a replica that
// has not received the delete yet.
func TestDocker_ValkeyStore_ReplicaLagNeverBringsBackADeletedFlag(t *testing.T) {
	t.Parallel()

	primary, replica := segmenttest.StartReplicaPair(t)
	admin := adminOn(t, primary)
	onReplica := adminOn(t, replica)

	for _, name := range []string{"one", "two"} {
		require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, name, flagOne))
	}

	primary.AwaitReplica(t, replica)

	fwd := startForwarder(t, replica.Addrs[0])
	fwdServer := &segmenttest.Server{Addrs: []string{fwd.listener.Addr().String()}}
	store := realStore(t, fwdServer, func(cfg *valkeystore.Config) {
		cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
	})

	first, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"one":`+flagOne+`,"two":`+flagOne+`}`, string(first.Bytes), "the replica holds both flags")

	// the replica is cut off and keeps both flags; the flag is deleted on the primary and the relay reads the primary
	require.NoError(t, onReplica.Do(t.Context(),
		onReplica.B().Arbitrary("REPLICAOF").Args("127.0.0.1", "1").Build()).Error())
	require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, "one", ""))

	fwd.route(primary.Addrs[0])

	second, err := read(t.Context(), store, goffKey, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"two":`+flagOne+`}`, string(second.Bytes), "the primary no longer holds the flag")

	// the next read is answered by the stale replica, which still holds it: the flag stays gone
	fwd.route(replica.Addrs[0])

	_, err = read(t.Context(), store, goffKey, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the stale replica does not bring the deleted flag back")

	stats := store.Stats()
	require.Len(t, stats, 1)
	assert.True(t, stats[0].Stats.Lagging)
	assert.Positive(t, stats[0].Stats.StaleFullReads)
}
