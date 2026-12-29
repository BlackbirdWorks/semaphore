//go:build docker

package valkeysegment_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	handOverMembers  = 20_000
	handOverReplicas = 1
	// handOverWait bounds a step of the cluster: an election or the spread of a new slot owner.
	handOverWait = time.Minute
)

// clusterNode is one line of CLUSTER NODES.
type clusterNode struct {
	id, port, primaryID string
	primary             bool
	from, to            int // the slots of a primary
}

// TestE2EScanSurvivesAHandOverOfTheSlot hands the slot of a set over between two pages of a snapshot read on a real
// cluster: the published set holds every member.
func TestE2EScanSurvivesAHandOverOfTheSlot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handOver func(t *testing.T, cli nodeCLI, nodes []clusterNode, owner clusterNode, slot string)
		name     string
	}{
		{name: "CLUSTER FAILOVER", handOver: failoverSlot},
		{name: "MIGRATE", handOver: migrateSlot},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opt, cli := startClusterNodes(t, clusterNodes*(1+handOverReplicas), handOverReplicas)
			client, err := valkey.NewClient(*opt)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			ids := make([]string, handOverMembers)
			for i := range ids {
				ids[i] = "member-" + strconv.Itoa(i)
			}

			for chunk := range slices.Chunk(ids, redisproto.ScanCount) {
				require.NoError(t, client.Do(context.Background(),
					client.B().Sadd().Key(snapSetKey).Member(chunk...).Build()).Error())
			}

			keySlot, err := cli(strconv.Itoa(clusterBasePort), "cluster", "keyslot", snapSetKey)
			require.NoError(t, err)

			slot, err := strconv.Atoi(keySlot)
			require.NoError(t, err)

			nodes := clusterNodesOf(t, cli)
			owner := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool {
				return n.primary && slot >= n.from && slot <= n.to
			})]

			// the replica is in step with the primary before any hand-over
			awaitCLI(t, cli, owner.port, "1", "wait", "1", "0")

			opt.AlwaysPipelining = true
			prov, err := valkeysegment.Dial(opt, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
				Timeout:  handOverWait,
			})
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			moved := false
			source := &midScan{Provider: prov, after: redisproto.ScanCount, move: func() {
				moved = true

				tt.handOver(t, cli, nodes, owner, keySlot)
			}}

			holder, err := snapshot.New(snapAlpha, source, snapshot.Options{})
			require.NoError(t, err)

			// the first pass moves the slot; a pass may fail while the client still learns the new owner
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				assert.NoError(c, holder.Refresh(context.Background()))
			}, handOverWait, time.Millisecond)
			require.True(t, moved, "the slot was handed over in the middle of a scan")

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, ids, slices.Collect(set.All()))
		})
	}
}

func clusterNodesOf(t *testing.T, cli nodeCLI) []clusterNode {
	t.Helper()

	out, err := cli(strconv.Itoa(clusterBasePort), "cluster", "nodes")
	require.NoError(t, err)

	var nodes []clusterNode

	for line := range strings.Lines(out) {
		fields := strings.Fields(line)
		require.GreaterOrEqual(t, len(fields), 8, line)

		_, address, _ := strings.Cut(fields[1], ":")
		port, _, _ := strings.Cut(address, "@")
		node := clusterNode{
			id:        fields[0],
			port:      port,
			primaryID: fields[3],
			primary:   strings.Contains(fields[2], "master"),
		}

		if node.primary && len(fields) > 8 {
			from, to, _ := strings.Cut(fields[8], "-")

			node.from, err = strconv.Atoi(from)
			require.NoError(t, err)

			node.to, err = strconv.Atoi(to)
			require.NoError(t, err)
		}

		nodes = append(nodes, node)
	}

	return nodes
}

// awaitCLI runs the command on the node until it answers with a line that contains want.
func awaitCLI(t *testing.T, cli nodeCLI, port, want string, args ...string) {
	t.Helper()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		out, err := cli(port, args...)
		assert.NoError(c, err)
		assert.Contains(c, out, want)
	}, handOverWait, 50*time.Millisecond)
}

// failoverSlot makes the replica of the owner the primary.
func failoverSlot(t *testing.T, cli nodeCLI, nodes []clusterNode, owner clusterNode, _ string) {
	t.Helper()

	replica := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool { return n.primaryID == owner.id })]

	awaitCLI(t, cli, replica.port, "OK", "cluster", "failover")
	awaitCLI(t, cli, replica.port, "role:master", "info", "replication")
	awaitCLI(t, cli, owner.port, "role:slave", "info", "replication")
}

// migrateSlot moves the set and then its slot to another primary.
func migrateSlot(t *testing.T, cli nodeCLI, nodes []clusterNode, owner clusterNode, slot string) {
	t.Helper()

	target := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool { return n.primary && n.id != owner.id })]

	awaitCLI(t, cli, target.port, "OK", "cluster", "setslot", slot, "importing", owner.id)
	awaitCLI(t, cli, owner.port, "OK", "cluster", "setslot", slot, "migrating", target.id)
	awaitCLI(t, cli, owner.port, "OK", "migrate", "127.0.0.1", target.port, snapSetKey, "0", "30000")
	awaitCLI(t, cli, target.port, "OK", "cluster", "setslot", slot, "node", target.id)
	awaitCLI(t, cli, owner.port, "OK", "cluster", "setslot", slot, "node", target.id)
}
