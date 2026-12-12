//go:build docker

package segments_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

const clusterMembers = 3_000

// TestDocker_clusterKeysLayoutScan: a Set of a keys-layout segment on a cluster, whose member keys are spread over the
// three primaries, reads every primary (each one answers SCAN) and gives exact results.
func TestDocker_clusterKeysLayoutScan(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartCluster(t)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, definitions())
	require.NoError(t, err)

	ids := make([]string, clusterMembers)
	for i := range ids {
		ids[i] = "member-" + strconv.Itoa(i)
	}

	seedMembers(t, client, segCats, ids)

	nodes := client.Nodes()
	require.Len(t, nodes, 3, "three primaries")

	for addr, node := range nodes {
		require.NoError(t, node.Do(instantCtx(t), node.B().ConfigResetstat().Build()).Error(), addr)
	}

	// two members leave, two come
	want := append([]string{freshOne, freshTwo}, ids[2:]...)

	rep, err := writer.Set(instantCtx(t), segCats, want)
	require.NoError(t, err)

	assert.EqualValues(t, 2, rep.Added)
	assert.EqualValues(t, 2, rep.Removed)
	assert.EqualValues(t, clusterMembers-2, rep.Unchanged)

	for addr, node := range nodes {
		assert.Positive(t, scanCalls(t, node, "scan"), "the primary %s was scanned", addr)
	}

	for _, id := range []string{ids[0], ids[1]} {
		n, existsErr := client.Do(instantCtx(t), client.B().Exists().Key(catsKey+id).Build()).AsInt64()
		require.NoError(t, existsErr)
		assert.Zero(t, n, "removed %s", id)
	}

	for _, id := range []string{freshOne, freshTwo, ids[2], ids[clusterMembers-1]} {
		n, existsErr := client.Do(instantCtx(t), client.B().Exists().Key(catsKey+id).Build()).AsInt64()
		require.NoError(t, existsErr)
		assert.EqualValues(t, 1, n, "present %s", id)
	}

	// a second call finds nothing to change: the cluster holds exactly the list
	again, err := writer.Set(instantCtx(t), segCats, want)
	require.NoError(t, err)

	assert.Zero(t, again.Added)
	assert.Zero(t, again.Removed)
	assert.EqualValues(t, clusterMembers, again.Unchanged)
}
