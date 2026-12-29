//go:build docker

package valkeysegment_test

import (
	"context"
	"errors"
	"fmt"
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

			seedReplicated(t, client, ids)

			keySlot, err := cli(strconv.Itoa(clusterBasePort), "cluster", "keyslot", snapSetKey)
			require.NoError(t, err)

			slot, err := strconv.Atoi(keySlot)
			require.NoError(t, err)

			nodes := clusterNodesOf(t, cli)
			owner := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool {
				return n.primary && slot >= n.from && slot <= n.to
			})]

			// the replica holds the set before any hand-over
			replica := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool { return n.primaryID == owner.id })]
			keys, err := cli(replica.port, "dbsize")
			require.NoError(t, err)
			require.Equal(t, "1", keys, "the keys of the replica")

			opt.AlwaysPipelining = true
			prov, err := valkeysegment.Dial(opt, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
				Timeout:  handOverWait,
			})
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			moved := false
			history := []string{} // the state of the nodes around the hand-over and the result of every refresh
			source := &midScan{Provider: prov, after: redisproto.ScanCount, move: func() {
				moved = true

				history = append(history, "before the hand-over: "+nodesState(cli, nodes))
				tt.handOver(t, cli, nodes, owner, keySlot)
				history = append(history, "after the hand-over: "+nodesState(cli, nodes))
			}}

			holder, err := snapshot.New(snapAlpha, source, snapshot.Options{})
			require.NoError(t, err)

			// the first pass moves the slot; a pass may fail while the client still learns the new owner. Whatever a
			// pass returns, the holder holds no set or the whole set
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				refreshErr := holder.Refresh(context.Background())
				history = append(history, fmt.Sprintf("refresh: %v", refreshErr))

				if set, _ := holder.Held(); set != nil {
					assert.Equal(t, len(ids), set.Len(), "a published set is whole\n%s", strings.Join(history, "\n"))
				}

				assert.NoError(collect, refreshErr)
			}, handOverWait, time.Millisecond)
			require.True(t, moved, "the slot was handed over in the middle of a scan")

			set, _ := holder.Held()
			require.NotNil(t, set)

			missing, extra := difference(ids, slices.Collect(set.All()))
			assert.Empty(t, append(missing, extra...), "%d members missing, %d extra\n%s\n%s",
				len(missing), len(extra), strings.Join(history, "\n"), nodesState(cli, nodes))
		})
	}
}

// seedReplicated writes the set and waits until a replica has acknowledged the writes: WAIT counts only the writes of
// its own connection, so all of it goes out on one.
func seedReplicated(t *testing.T, client valkey.Client, ids []string) {
	t.Helper()

	require.NoError(t, client.Dedicated(func(conn valkey.DedicatedClient) error {
		for chunk := range slices.Chunk(ids, redisproto.ScanCount) {
			err := conn.Do(context.Background(), conn.B().Sadd().Key(snapSetKey).Member(chunk...).Build()).Error()
			if err != nil {
				return fmt.Errorf("seeding the set: %w", err)
			}
		}

		acked, err := conn.Do(context.Background(),
			conn.B().Wait().Numreplicas(handOverReplicas).Timeout(handOverWait.Milliseconds()).Build()).AsInt64()
		if err != nil {
			return fmt.Errorf("waiting for the replica: %w", err)
		}

		assert.EqualValues(t, handOverReplicas, acked, "the replicas that have the set")

		return nil
	}))
}

// difference returns the members of want that got lacks, and those of got that want lacks.
func difference(want, got []string) ([]string, []string) {
	slices.Sort(got)

	sorted := slices.Sorted(slices.Values(want))

	var missing, extra []string

	for _, id := range sorted {
		if _, found := slices.BinarySearch(got, id); !found {
			missing = append(missing, id)
		}
	}

	for _, id := range got {
		if _, found := slices.BinarySearch(sorted, id); !found {
			extra = append(extra, id)
		}
	}

	return missing, extra
}

// nodesState is the role, the replication offset and the number of keys of every node, for a failure message.
func nodesState(cli nodeCLI, nodes []clusterNode) string {
	var out strings.Builder

	for _, node := range nodes {
		info, infoErr := cli(node.port, "info", "replication")
		keys, keysErr := cli(node.port, "dbsize")
		_, _ = fmt.Fprintf(&out, "\n  %s keys=%s", node.port, keys)

		for line := range strings.Lines(info) {
			if strings.HasPrefix(line, "role:") || strings.HasPrefix(line, "master_repl_offset:") {
				_, _ = out.WriteString(" " + strings.TrimSpace(line))
			}
		}

		err := errors.Join(infoErr, keysErr)
		if err != nil {
			_, _ = out.WriteString(" " + err.Error())
		}
	}

	return out.String()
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
