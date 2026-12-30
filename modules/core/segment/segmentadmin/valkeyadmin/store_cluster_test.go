package valkeyadmin_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// keyA is a key under the prefix of the scans.
const (
	// cmdScan is the command of a scan of keys.
	cmdScan = "SCAN"
	keyA    = "p:a"
	keyB    = "p:b"
	keyC    = "p:c"
)

// panicText is in the value of the panic of panicClient: it must reach neither the error nor the log.
const panicText = "boom from the client"

// panicClient is a node whose client panics when it is asked for its command, on its own connection or a dedicated one.
type panicClient struct {
	valkey.Client

	command string
}

// panicConn is a dedicated connection of a panicClient.
type panicConn struct {
	valkey.DedicatedClient

	command string
}

// panicCluster is a cluster client whose first node (by address) panics on its command, or all of them (every).
type panicCluster struct {
	valkey.Client

	command string
	every   bool
}

// clusterStore is a store over a cluster client of three stub masters; each master holds the keys named for it.
func clusterStore(t *testing.T, keys [][]string) (*valkeyadmin.Store, []*admintest.Stub) {
	t.Helper()

	nodes := admintest.StartStubCluster(t, len(keys))

	for i, node := range nodes {
		for _, key := range keys[i] {
			_, err := node.Seed(t.Context(), key, []string{"m"}, 0)
			require.NoError(t, err)
		}
	}

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{nodes[0].Addr()}, DisableCache: true})
	require.NoError(t, err)

	store := valkeyadmin.New(client)
	t.Cleanup(store.Close)

	return store, nodes
}

func TestStore_EachKey_cluster(t *testing.T) {
	t.Parallel()

	keys := [][]string{{keyA, keyB}, {keyC}, {"p:d", "p:e"}}

	tests := []struct {
		visitErr  error
		wantErr   error
		name      string
		want      []string
		wantCalls int
	}{
		{name: "every master is read", want: []string{keyA, keyB, keyC, "p:d", "p:e"}, wantCalls: 3},
		{name: "an error of visit ends the call once", visitErr: errStopScan, wantErr: errStopScan, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, _ := clusterStore(t, keys)

			var (
				got   []string
				calls int
			)

			err := store.EachKey(t.Context(), "p:", func(page []string) error {
				calls++

				if tt.visitErr != nil {
					return tt.visitErr
				}

				got = append(got, page...)

				return nil
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			slices.Sort(got)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantCalls, calls)
		})
	}
}

// TestStore_EachKey_nodeError: a node that fails ends the scan of the others (they are held by their server, and would
// never end otherwise); the call returns that error once and visit is not called.
func TestStore_EachKey_nodeError(t *testing.T) {
	t.Parallel()

	store, nodes := clusterStore(t, [][]string{{keyA}, {keyB}, {keyC}})

	nodes[0].FailScan()
	nodes[1].HoldScan(t)
	nodes[2].HoldScan(t)

	calls := 0

	err := store.EachKey(t.Context(), "p:", func([]string) error {
		calls++

		return nil
	})

	require.ErrorIs(t, err, segmentadmin.ErrStore)
	require.ErrorContains(t, err, "SCAN")
	assert.Zero(t, calls)

	scans := make([]int, len(nodes))

	for i, node := range nodes {
		scans[i] = node.Commands("SCAN")
	}

	assert.Equal(t, []int{1, 0, 0}, scans, "the held nodes never ran their scan")
}

func (c panicClient) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if cmd.Commands()[0] == c.command {
		panic(panicText)
	}

	return c.Client.Do(ctx, cmd)
}

func (c panicClient) Dedicated(fn func(valkey.DedicatedClient) error) error {
	err := c.Client.Dedicated(func(conn valkey.DedicatedClient) error {
		return fn(panicConn{DedicatedClient: conn, command: c.command})
	})
	if err != nil {
		return fmt.Errorf("dedicated: %w", err)
	}

	return nil
}

func (c panicConn) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if cmd.Commands()[0] == c.command {
		panic(panicText)
	}

	return c.DedicatedClient.Do(ctx, cmd)
}

func (c panicCluster) Nodes() map[string]valkey.Client {
	nodes := c.Client.Nodes()
	first := slices.Min(slices.Collect(maps.Keys(nodes)))
	out := make(map[string]valkey.Client, len(nodes))

	for addr, node := range nodes {
		out[addr] = node

		if addr == first || c.every {
			out[addr] = panicClient{Client: node, command: c.command}
		}
	}

	return out
}

// TestStore_EachKey_nodePanic: a panic of the client in the scan of one master is the error of the scan, which names
// the node and never shows the value of the panic. The other masters, held by their server, are stopped and joined, no
// page reaches visit, and the process lives.
func TestStore_EachKey_nodePanic(t *testing.T) {
	t.Parallel()

	nodes := admintest.StartStubCluster(t, 3)

	for i, node := range nodes {
		_, err := node.Seed(t.Context(), []string{keyA, keyB, keyC}[i], []string{"m"}, 0)
		require.NoError(t, err)

		node.HoldScan(t)
	}

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{nodes[0].Addr()}, DisableCache: true})
	require.NoError(t, err)

	store := valkeyadmin.New(panicCluster{Client: client, command: cmdScan})
	t.Cleanup(store.Close)

	calls := 0

	err = store.EachKey(t.Context(), "p:", func([]string) error {
		calls++

		return nil
	})

	require.ErrorIs(t, err, panicguard.ErrPanic)
	require.ErrorContains(t, err, "scan of node 127.0.0.1:")
	assert.NotContains(t, err.Error(), panicText)
	assert.Zero(t, calls, "no page of a scan that failed")
}

// TestStore_EachKey_clientPanicOutsideTheWorkers: a panic of the client in the call for the roles of the nodes, and in
// the scan of a single node (no worker is started), is the error of the call as well, and never shows the panic value.
func TestStore_EachKey_clientPanicOutsideTheWorkers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build   func(t *testing.T) valkey.Client
		name    string
		wantErr string
	}{
		{name: "the scan of a single node", wantErr: "scan of node single", build: func(t *testing.T) valkey.Client {
			t.Helper()

			srv := admintest.StartStub(t, false)
			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)

			return panicClient{Client: client, command: cmdScan}
		}},
		{name: "the roles of the nodes", wantErr: "roles of the nodes", build: func(t *testing.T) valkey.Client {
			t.Helper()

			nodes := admintest.StartStubCluster(t, 2)
			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{nodes[0].Addr()}, DisableCache: true,
			})
			require.NoError(t, err)

			return panicCluster{Client: client, command: "ROLE", every: true}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := valkeyadmin.New(tt.build(t))
			t.Cleanup(store.Close)

			err := store.EachKey(t.Context(), "p:", func([]string) error { return nil })

			require.ErrorIs(t, err, panicguard.ErrPanic)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), panicText)
		})
	}
}

// TestStore_EachKey_visitPanic: a panic of visit (user code of the writer SDK) is the error of the scan on every
// topology, with the type of the panic in the log and never its value, in the error or in the log.
func TestStore_EachKey_visitPanic(t *testing.T) {
	t.Parallel()

	secret := secretValue(t)

	tests := []struct {
		build func(t *testing.T) segmentadmin.Store
		name  string
	}{
		{name: "one node", build: func(t *testing.T) segmentadmin.Store {
			t.Helper()

			srv := admintest.StartStub(t, false)
			store := maker()(t, srv.Addr())
			t.Cleanup(store.Close)

			_, err := srv.Seed(t.Context(), keyA, []string{"m"}, 0)
			require.NoError(t, err)

			return store
		}},
		{name: "cluster", build: func(t *testing.T) segmentadmin.Store {
			t.Helper()

			store, _ := clusterStore(t, [][]string{{keyA}, {keyB}, {keyC}})

			return store
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))
			store := tt.build(t)

			err := store.EachKey(ctx, "p:", func([]string) error { panic(secret) })

			require.ErrorIs(t, err, panicguard.ErrPanic)
			assert.NotContains(t, err.Error(), secret)
			assert.NotContains(t, logs.String(), secret)
			assert.Contains(t, logs.String(), "panicType=string")
		})
	}
}

// secretValue is a value that looks like key material, built at run time.
func secretValue(t *testing.T) string {
	t.Helper()

	raw, err := base64.StdEncoding.DecodeString("QUtJQVRFU1RLRVkvc2VjcmV0K3ZhbHVl")
	require.NoError(t, err)

	return string(raw)
}

// TestStore_EachKey_badRole: a node that answers ROLE with an empty array, or with a first element that is no name, is
// a store error that names ROLE, not a panic and not a node that is skipped: a scan never goes on with part of the
// shards, and nothing is scanned.
func TestStore_EachKey_badRole(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		bad  func(*admintest.Stub)
		on   []int
	}{
		{name: "empty, the first node", bad: (*admintest.Stub).EmptyRole, on: []int{0}},
		{name: "empty, every node", bad: (*admintest.Stub).EmptyRole, on: []int{0, 1, 2}},
		{name: "not a name, the first node", bad: (*admintest.Stub).WrongRole, on: []int{0}},
		{name: "not a name, every node", bad: (*admintest.Stub).WrongRole, on: []int{0, 1, 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, nodes := clusterStore(t, [][]string{{keyA}, {keyB}, {keyC}})

			for _, i := range tt.on {
				tt.bad(nodes[i])
			}

			calls := 0
			err := store.EachKey(t.Context(), "p:", func([]string) error {
				calls++

				return nil
			})

			require.ErrorIs(t, err, segmentadmin.ErrStore)
			require.ErrorContains(t, err, "ROLE")
			require.NotErrorIs(t, err, panicguard.ErrPanic)
			assert.Zero(t, calls)
		})
	}
}
