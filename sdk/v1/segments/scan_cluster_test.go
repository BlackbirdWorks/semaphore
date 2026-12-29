package segments_test

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

func valkeyClusterWriter(t *testing.T, srv *admintest.Stub, def *segments.Definition) *segments.Writer {
	t.Helper()

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{srv.Addr()}, DisableCache: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{*def})
	require.NoError(t, err)

	return writer
}

func redisClusterWriter(t *testing.T, srv *admintest.Stub, def *segments.Definition) *segments.Writer {
	t.Helper()

	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{srv.Addr()}, MaxRetries: -1})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Close() })

	backend, err := redisstore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{*def})
	require.NoError(t, err)

	return writer
}

// TestWriter_unprovenCount pins that a write of a keys layout segment of a cluster whose members cannot be counted
// succeeds and records the metadata without a count, while a call that plans a diff fails before it writes.
func TestWriter_unprovenCount(t *testing.T) {
	t.Parallel()

	def := segments.Definition{Name: segVIP, Key: "p:", Mode: segments.ModeLookup, Layout: segments.LayoutKeys}

	migrating := func(nodes []*admintest.Stub) { nodes[0].SlotViews("0-5461 [93->-node1]") }
	refused := func(nodes []*admintest.Stub) {
		for _, node := range nodes {
			node.DenyClusterNodes(true)
		}
	}
	healthy := func([]*admintest.Stub) {}

	type call func(ctx context.Context, w *segments.Writer) (*segments.Report, error)

	add := func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
		return w.Add(ctx, segVIP, []string{"c"})
	}
	remove := func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
		return w.Remove(ctx, segVIP, []string{"a"})
	}
	bump := func(ctx context.Context, w *segments.Writer) (*segments.Report, error) { return w.Bump(ctx, segVIP) }
	set := func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
		return w.Set(ctx, segVIP, []string{"a", "c"})
	}

	tests := []struct {
		wantErr        error
		fault          func(nodes []*admintest.Stub)
		call           call
		name           string
		wantVersion    int64
		wantHasMembers bool
	}{
		{name: "add, healthy", fault: healthy, call: add, wantVersion: 2, wantHasMembers: true},
		{name: "add, migrating slot", fault: migrating, call: add, wantVersion: 2},
		{name: "add, nodes refused", fault: refused, call: add, wantVersion: 2},
		{name: "remove, migrating slot", fault: migrating, call: remove, wantVersion: 2},
		{name: "remove, nodes refused", fault: refused, call: remove, wantVersion: 2},
		{name: "bump, migrating slot", fault: migrating, call: bump, wantVersion: 2},
		{name: "bump, nodes refused", fault: refused, call: bump, wantVersion: 2},
		{
			name: "set, migrating slot", fault: migrating, call: set, wantErr: segment.ErrScanInterrupted,
			wantVersion: 1, wantHasMembers: true,
		},
		{
			name: "set, nodes refused", fault: refused, call: set, wantErr: segmentadmin.ErrStore,
			wantVersion: 1, wantHasMembers: true,
		},
	}

	writers := map[string]writerOfStub{"valkey-go": valkeyClusterWriter, "go-redis": redisClusterWriter}

	for kind, open := range writers {
		for _, tt := range tests {
			t.Run(kind+", "+tt.name, func(t *testing.T) {
				t.Parallel()

				nodes := admintest.StartStubCluster(t, 3)
				writer := open(t, nodes[0], &def)

				_, err := writer.Set(t.Context(), segVIP, []string{"a", "b"})
				require.NoError(t, err)

				tt.fault(nodes)

				_, err = tt.call(t.Context(), writer)
				require.ErrorIs(t, err, tt.wantErr)

				// Stat scans, so the cluster is healed before it reads the metadata
				for _, node := range nodes {
					node.DenyClusterNodes(false)
					node.SlotViews()
				}

				stats, err := writer.Stat(t.Context(), segVIP)
				require.NoError(t, err)
				assert.Equal(t, tt.wantVersion, stats.Meta.Version, "version")
				assert.Equal(t, tt.wantHasMembers, stats.Meta.HasMembers, "has a count")
				assert.False(t, stats.Meta.UpdatedAt.IsZero(), "updatedAt")
				assert.Empty(t, stats.Meta.Pending, "pending mark")
			})
		}
	}
}
