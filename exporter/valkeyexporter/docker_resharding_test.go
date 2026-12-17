//go:build docker

package valkeyexporter_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	reshardAttempts = 10
	reshardNodes    = 3
	reshardBasePort = 7000
	migrateMillis   = 5000
)

// replyCounter counts the redirections that the servers send on the connections of the exporter.
type replyCounter struct {
	net.Conn

	moved, ask, tryagain *atomic.Int64
}

func (c replyCounter) Read(p []byte) (int, error) {
	read, err := c.Conn.Read(p)
	c.moved.Add(int64(bytes.Count(p[:read], []byte("-MOVED "))))
	c.ask.Add(int64(bytes.Count(p[:read], []byte("-ASK "))))
	c.tryagain.Add(int64(bytes.Count(p[:read], []byte("TRYAGAIN"))))

	if err != nil {
		return read, fmt.Errorf("read: %w", err)
	}

	return read, nil
}

// slotMove moves one slot from a node to another in steps that the test takes between flushes.
type slotMove struct {
	src, dst     valkey.Client
	srcID, dstID string
	dstPort      int64
	slot         int64
}

func must(t *testing.T, client valkey.Client, cmd valkey.Completed) {
	t.Helper()

	require.NoError(t, client.Do(t.Context(), cmd).Error())
}

func (m *slotMove) begin(t *testing.T) {
	t.Helper()

	must(t, m.dst, m.dst.B().ClusterSetslot().Slot(m.slot).Importing().NodeId(m.srcID).Build())
	must(t, m.src, m.src.B().ClusterSetslot().Slot(m.slot).Migrating().NodeId(m.dstID).Build())
}

// move sends up to count of the keys that the source still holds in the slot; zero count sends all.
func (m *slotMove) move(t *testing.T, count int) {
	t.Helper()

	keys, err := m.src.Do(t.Context(), m.src.B().ClusterGetkeysinslot().Slot(m.slot).Count(1000).Build()).AsStrSlice()
	require.NoError(t, err)

	if count > 0 && len(keys) > count {
		keys = keys[:count]
	}

	if len(keys) > 0 {
		must(t, m.src, m.src.B().Migrate().Host("127.0.0.1").Port(m.dstPort).Key("").
			DestinationDb(0).Timeout(migrateMillis).Keys(keys...).Build())
	}
}

func (m *slotMove) finish(t *testing.T) {
	t.Helper()

	must(t, m.dst, m.dst.B().ClusterSetslot().Slot(m.slot).Node().NodeId(m.dstID).Build())
	must(t, m.src, m.src.B().ClusterSetslot().Slot(m.slot).Node().NodeId(m.dstID).Build())
}

// nodes are clients of each single node of the cluster, with the ids of the nodes.
func nodes(t *testing.T, srv *segmenttest.Server) ([]valkey.Client, []string) {
	t.Helper()

	clients := make([]valkey.Client, reshardNodes)
	ids := make([]string, reshardNodes)

	for i := range clients {
		opt := srv.ValkeyOption()
		opt.InitAddress = []string{"127.0.0.1:" + strconv.Itoa(reshardBasePort+i)}
		opt.ForceSingleClient = true

		client, err := valkey.NewClient(opt)
		require.NoError(t, err)
		t.Cleanup(client.Close)

		clients[i] = client
		ids[i], err = client.Do(t.Context(), client.B().ClusterMyid().Build()).ToString()
		require.NoError(t, err)
	}

	return clients, ids
}

// planFor makes the move of the slot of a flag set to the node after its owner.
func planFor(t *testing.T, admin valkey.Client, clients []valkey.Client, ids []string, key string) *slotMove {
	t.Helper()

	slot, err := admin.Do(t.Context(), admin.B().ClusterKeyslot().Key(key).Build()).AsInt64()
	require.NoError(t, err)

	for i, client := range clients {
		held, countErr := client.Do(t.Context(), client.B().ClusterCountkeysinslot().Slot(slot).Build()).AsInt64()
		require.NoError(t, countErr)

		if held > 0 {
			next := (i + 1) % reshardNodes

			return &slotMove{
				src: client, dst: clients[next], srcID: ids[i], dstID: ids[next],
				dstPort: int64(reshardBasePort + next), slot: slot,
			}
		}
	}

	require.FailNow(t, "no node holds the keys of the flag set")

	return nil
}

// feeder flushes the same batch again and again, as the manager does: a flush that fails is sent again whole.
type feeder struct {
	exp    *valkeyexporter.Exporter
	events []exporter.ExportableEvent
	sent   int
	failed int
}

// flush sends the batch until it passes; onFail runs after each flush that fails.
func (f *feeder) flush(t *testing.T, onFail func()) {
	t.Helper()

	for range reshardAttempts {
		exportErr := f.exp.Export(t.Context(), f.events)
		if exportErr == nil {
			f.sent++

			return
		}

		t.Logf("flush failed, sent again: %v", exportErr)

		f.failed++

		onFail()
	}

	require.FailNow(t, "the flush does not pass after resends")
}

// TestExporter_Export_RealClusterResharding: the slots of three flag sets move to another node of a real cluster
// between flushes (importing and migrating, one key moved, all keys moved with the slot still migrating, the slot
// handed over). A flush that fails is sent again whole; every count is stored once.
func TestExporter_Export_RealClusterResharding(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartCluster(t)

	var moved, ask, tryagain atomic.Int64

	option := srv.ValkeyOption()
	option.DialCtxFn = func(ctx context.Context, addr string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
		conn, err := srv.Dial(ctx, "tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("dial: %w", err)
		}

		return replyCounter{Conn: conn, moved: &moved, ask: &ask, tryagain: &tryagain}, nil
	}

	exp := &valkeyexporter.Exporter{
		Dial:      func() (valkey.Client, error) { return valkey.NewClient(option) },
		KeyPrefix: "p", HourlyRetention: time.Hour, Now: now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	admin, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	clients, ids := nodes(t, srv)
	used := now().Add(-time.Minute)
	sets := []string{"alpha", "beta", "gamma"}
	feed := &feeder{exp: exp}

	for _, set := range sets {
		feed.events = append(feed.events, usage(set, "f1", 1, used), usage(set, "f2", 1, used))
	}

	feed.flush(t, func() { require.FailNow(t, "the flush fails before the migration") })

	plans := make([]*slotMove, len(sets))
	for i, set := range sets {
		plans[i] = planFor(t, admin, clients, ids, hourKey("p", set, hourOf(used)))
	}

	// the migration advances after each flush, and after each attempt that fails: a transaction that names a key that
	// the migrating node does not hold (each flush writes a new delivery marker) is refused until the slot is handed over
	steps := []func(m *slotMove){
		func(m *slotMove) { m.begin(t) },
		func(m *slotMove) { m.move(t, 1) },
		func(m *slotMove) { m.move(t, 0) },
		func(m *slotMove) { m.finish(t) },
	}
	next := 0

	advance := func() {
		require.Less(t, next, len(steps), "the migration is done and the flush still fails")

		for _, plan := range plans {
			steps[next](plan)
		}

		next++
	}

	advance()

	for next < len(steps) {
		feed.flush(t, advance)

		if next < len(steps) {
			advance()
		}
	}

	feed.flush(t, func() { require.FailNow(t, "a flush fails after the migration") })

	require.Positive(t, feed.failed, "the migration met the exporter")

	for _, set := range sets {
		hash := admin.B().Hgetall().Key(hourKey("p", set, hourOf(used))).Build()
		got, hashErr := admin.Do(t.Context(), hash).AsIntMap()
		require.NoError(t, hashErr)
		assert.Equal(t, map[string]int64{"f1": int64(feed.sent), "f2": int64(feed.sent)}, got, set)
	}

	assert.Zero(t, exp.Dropped(), "no count is dropped")
	assert.Zero(t, exp.Remembered(), "nothing is left to send again")
	assert.False(t, exp.ReadOnly())
	t.Logf("flushes %d, flushes sent again %d, MOVED %d, ASK %d, TRYAGAIN %d",
		feed.sent, feed.failed, moved.Load(), ask.Load(), tryagain.Load())
}
