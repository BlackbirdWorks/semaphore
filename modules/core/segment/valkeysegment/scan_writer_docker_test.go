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

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// writerHandOverMembers is more than one page of the scan of a writer.
const writerHandOverMembers = 30_000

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

// TestE2EWriterScanSurvivesAHandOverOfTheSlot hands the slot of a set over between two pages of the read of a writer on
// a real cluster: the plan of the list that the set holds changes nothing, or the call fails.
func TestE2EWriterScanSurvivesAHandOverOfTheSlot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handOver    func(t *testing.T, cli nodeCLI, nodes []clusterNode, owner clusterNode, slot string)
		name        string
		wantAdded   int64
		wantRemoved int64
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

			ids := make([]string, writerHandOverMembers)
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

			inner, err := valkeystore.New(client)
			require.NoError(t, err)

			history := []string{}
			moved := false
			backend := &midWriterScan{Store: inner, move: func() {
				moved = true

				tt.handOver(t, cli, nodes, owner, keySlot)
			}}

			writer, err := segments.New(backend, []segments.Definition{{Name: snapAlpha, Key: snapSetKey}})
			require.NoError(t, err)

			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				diff, diffErr := writer.Diff(context.Background(), snapAlpha, ids)
				if diffErr != nil {
					history = append(history, fmt.Sprintf("diff: %v", diffErr))
					assert.NoError(collect, diffErr)

					return
				}

				history = append(history,
					fmt.Sprintf("diff: add %d, remove %d", diff.Added(), diff.Removed()))
				assert.Equal(t, [2]int64{tt.wantAdded, tt.wantRemoved}, [2]int64{diff.Added(), diff.Removed()},
					"a plan comes from a whole read\n%s", strings.Join(history, "\n"))
			}, handOverWait, time.Millisecond)
			require.True(t, moved, "the slot was handed over in the middle of a scan")
			t.Log(strings.Join(history, "\n"))
		})
	}
}
