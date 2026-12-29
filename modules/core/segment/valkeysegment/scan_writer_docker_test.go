//go:build docker

package valkeysegment_test

import (
	"context"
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
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	// writerHandOverMembers is more than one page of the scan of a writer.
	writerHandOverMembers = 30_000
	// memberPrefix is the prefix of a keys layout: its hash tag keeps every member key in one slot.
	memberPrefix = "member:{keys}:"
)

// midWriterScan is a store that runs move once, after the first page of the first scan.
type midWriterScan struct {
	*valkeystore.Store

	move func()
}

func (m *midWriterScan) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	err := m.Store.Scan(ctx, ref, func(ids []string) error {
		err := page(ids)

		if move := m.move; move != nil {
			m.move = nil

			move()
		}

		return err
	})
	if err != nil {
		return fmt.Errorf("scan: %w", err)
	}

	return nil
}

// seedReplicatedKeys writes one key for each id and waits for the replica.
func seedReplicatedKeys(t *testing.T, client valkey.Client, ids []string) {
	t.Helper()

	require.NoError(t, client.Dedicated(func(conn valkey.DedicatedClient) error {
		for chunk := range slices.Chunk(ids, redisproto.ScanCount) {
			cmds := make(valkey.Commands, len(chunk))
			for i, id := range chunk {
				cmds[i] = conn.B().Set().Key(memberPrefix + id).Value("1").Build()
			}

			for _, res := range conn.DoMulti(context.Background(), cmds...) {
				err := res.Error()
				if err != nil {
					return fmt.Errorf("seeding the member keys: %w", err)
				}
			}
		}

		acked, err := conn.Do(context.Background(),
			conn.B().Wait().Numreplicas(handOverReplicas).Timeout(handOverWait.Milliseconds()).Build()).AsInt64()
		if err != nil {
			return fmt.Errorf("waiting for the replica: %w", err)
		}

		assert.EqualValues(t, handOverReplicas, acked, "the replicas that have the keys")

		return nil
	}))
}

// migrateMemberKeys is [migrateSlot] for a slot that holds the keys of a keys layout.
func migrateMemberKeys(t *testing.T, cli nodeCLI, nodes []clusterNode, owner clusterNode, slot string) {
	t.Helper()

	target := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool { return n.primary && n.id != owner.id })]

	awaitCLI(t, cli, target.port, "OK", "cluster", "setslot", slot, "importing", owner.id)
	awaitCLI(t, cli, owner.port, "OK", "cluster", "setslot", slot, "migrating", target.id)

	keys, err := cli(owner.port, "cluster", "getkeysinslot", slot, strconv.Itoa(writerHandOverMembers))
	require.NoError(t, err)

	move := append([]string{"migrate", "127.0.0.1", target.port, "", "0", "30000", "keys"}, strings.Fields(keys)...)
	awaitCLI(t, cli, owner.port, "OK", move...)
	awaitCLI(t, cli, target.port, "OK", "cluster", "setslot", slot, "node", target.id)
	awaitCLI(t, cli, owner.port, "OK", "cluster", "setslot", slot, "node", target.id)
}

// TestE2EWriterScanSurvivesAHandOverOfTheSlot hands the slot of a set over between two pages of the read of a writer on
// a real cluster: the plan of the list that the set holds changes nothing, or the call fails.
func TestE2EWriterScanSurvivesAHandOverOfTheSlot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handOver    func(t *testing.T, cli nodeCLI, nodes []clusterNode, owner clusterNode, slot string)
		name        string
		wantAdded   int64
		wantRemoved int64
		keys        bool
	}{
		{name: "CLUSTER FAILOVER", handOver: failoverSlot},
		{name: "MIGRATE", handOver: migrateSlot},
		{name: "CLUSTER FAILOVER, keys layout", handOver: failoverSlot, keys: true},
		{name: "MIGRATE, keys layout", handOver: migrateMemberKeys, keys: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opt, cli := startClusterNodes(t, clusterNodes*(1+handOverReplicas), handOverReplicas)
			client, err := valkey.NewClient(*opt)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			ids := make([]string, writerHandOverMembers)
			for i := range ids {
				ids[i] = "member-" + strconv.Itoa(i)
			}

			def, slotKey := segments.Definition{Name: snapAlpha, Key: snapSetKey}, snapSetKey
			if tt.keys {
				def = segments.Definition{
					Name: snapAlpha, Key: memberPrefix, Mode: segments.ModeLookup, Layout: segments.LayoutKeys,
				}
				slotKey = memberPrefix + ids[0]

				seedReplicatedKeys(t, client, ids)
			} else {
				seedReplicated(t, client, ids)
			}

			keySlot, err := cli(strconv.Itoa(clusterBasePort), "cluster", "keyslot", slotKey)
			require.NoError(t, err)

			slot, err := strconv.Atoi(keySlot)
			require.NoError(t, err)

			nodes := clusterNodesOf(t, cli)
			owner := nodes[slices.IndexFunc(nodes, func(n clusterNode) bool {
				return n.primary && slot >= n.from && slot <= n.to
			})]

			inner, err := valkeystore.New(client)
			require.NoError(t, err)

			history := []string{}
			moved := false
			backend := &midWriterScan{Store: inner, move: func() {
				moved = true

				tt.handOver(t, cli, nodes, owner, keySlot)
			}}

			writer, err := segments.New(backend, []segments.Definition{def})
			require.NoError(t, err)

			// the hand-over runs inside the first read, on the test goroutine: its helpers may stop the test
			diff, diffErr := writer.Diff(context.Background(), snapAlpha, ids)

			require.True(t, moved, "the slot was handed over in the middle of a scan")

			if diffErr != nil { // the call may fail while the cluster settles: it is made again
				history = append(history, fmt.Sprintf("diff: %v", diffErr))

				require.EventuallyWithT(t, func(collect *assert.CollectT) {
					diff, diffErr = writer.Diff(context.Background(), snapAlpha, ids)
					assert.NoError(collect, diffErr)
				}, handOverWait, time.Millisecond)
			}

			history = append(history, fmt.Sprintf("diff: add %d, remove %d", diff.Added(), diff.Removed()))
			assert.Equal(t, [2]int64{tt.wantAdded, tt.wantRemoved}, [2]int64{diff.Added(), diff.Removed()},
				"a plan comes from a whole read\n%s", strings.Join(history, "\n"))
			t.Log(strings.Join(history, "\n"))
		})
	}
}
