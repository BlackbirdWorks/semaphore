package admintest_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

const setKey = "k"

// ownSlots is the slot fields of the server's own line in CLUSTER NODES, with the epoch before them.
func ownSlots(ctx context.Context, client *redis.Client) (string, error) {
	reply, err := client.ClusterNodes(ctx).Result()
	if err != nil {
		return "", fmt.Errorf("cluster nodes: %w", err)
	}

	var slots segmentadmin.SlotMap

	slots.Add("n", reply)

	view, err := slots.View()
	if err != nil {
		return fmt.Sprintf("whole=%t", slots.Whole()), fmt.Errorf("view: %w", err)
	}

	return view, nil
}

func slotRanges(ctx context.Context, _ *admintest.Stub, client *redis.Client) (string, error) {
	slots, err := client.Do(ctx, "CLUSTER", "SLOTS").Slice()
	if err != nil {
		return "", fmt.Errorf("cluster slots: %w", err)
	}

	var out strings.Builder

	for _, slot := range slots {
		fields, ok := slot.([]any)
		if ok && len(fields) > 1 {
			_, _ = fmt.Fprintf(&out, "%v-%v ", fields[0], fields[1])
		}
	}

	return out.String(), nil
}

func scriptedSlots(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
	node.SlotViews("0-16383", "")

	first, err := ownSlots(ctx, client)
	if err != nil {
		return "", err
	}

	second, err := ownSlots(ctx, client)

	return first + "|" + second, err
}

func scriptedEpochs(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
	node.Epochs("7", "8")

	first, err := ownSlots(ctx, client)
	if err != nil {
		return "", err
	}

	second, err := ownSlots(ctx, client)
	if err != nil {
		return "", err
	}

	third, err := ownSlots(ctx, client)

	return first + "|" + second + "|" + third, err
}

// heldScan tells whether a SCAN on an open connection ends with the timeout of its read, not with another error.
func heldScan(ctx context.Context, _ *admintest.Stub, client *redis.Client) (string, error) {
	err := client.Ping(ctx).Err() // the connection stays in the pool: the SCAN does not dial
	if err != nil {
		return "", fmt.Errorf("ping: %w", err)
	}

	_, _, err = client.WithTimeout(10*time.Millisecond).Scan(ctx, 0, "*", 10).Result()

	var netErr net.Error

	return strconv.FormatBool(errors.As(err, &netErr) && netErr.Timeout()), nil
}

func handedOverPage(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
	_, err := node.Seed(ctx, setKey, []string{"a", "b", "c"}, 0)
	if err != nil {
		return "", fmt.Errorf("seed: %w", err)
	}

	node.HandOverScans(1)

	_, _, dropped := client.SScan(ctx, setKey, 2, "", 2).Result()
	_, _, again := client.SScan(ctx, setKey, 2, "", 2).Result()

	return fmt.Sprintf("%t %t", dropped != nil, again != nil), nil
}

func pagedKeys(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
	for _, key := range []string{"a", "b", "c"} {
		_, err := node.Seed(ctx, key, []string{"m"}, 0)
		if err != nil {
			return "", fmt.Errorf("seed: %w", err)
		}
	}

	node.HandOverScans(0)

	first, cursor, err := client.Scan(ctx, 0, "*", 10).Result()
	if err != nil {
		return "", fmt.Errorf("first page: %w", err)
	}

	second, last, err := client.Scan(ctx, cursor, "*", 10).Result()

	return fmt.Sprintf("%d %d %d %d", len(first), cursor, len(second), last), err
}

// TestStartStubCluster pins what a stub of a cluster answers, and the faults that a test scripts on it.
func TestStartStubCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ask     func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error)
		name    string
		want    string
		wantErr string
		nodes   int
		hold    bool // hold every SCAN until the case ends
	}{
		{
			name: "the slots are shared in equal ranges", nodes: 3, want: "0-5461 5462-10922 10923-16383 ",
			ask: slotRanges,
		},
		{
			name: "a node of a cluster is a master", nodes: 2, want: "[master]",
			ask: func(ctx context.Context, _ *admintest.Stub, client *redis.Client) (string, error) {
				role, err := client.Do(ctx, "ROLE").Slice()

				return fmt.Sprint(role), err
			},
		},
		{
			name: "an empty role", nodes: 1, want: "[]",
			ask: func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
				node.EmptyRole()

				role, err := client.Do(ctx, "ROLE").Slice()

				return fmt.Sprint(role), err
			},
		},
		{
			name: "a role that is a number", nodes: 1, want: "[1]",
			ask: func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
				node.WrongRole()

				role, err := client.Do(ctx, "ROLE").Slice()

				return fmt.Sprint(role), err
			},
		},
		{
			name: "scripted slots, one view for each read", nodes: 1, want: "n 1 0-16383|n 1 0-16383",
			ask: scriptedSlots,
		},
		{
			name: "scripted epochs, the last one stays", nodes: 1, want: "n 7 0-16383|n 8 0-16383|n 8 0-16383",
			ask: scriptedEpochs,
		},
		{
			name: "no line of its own", nodes: 2, want: "whole=false", wantErr: "which slots the server serves",
			ask: func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
				node.VirtualSlots()

				return ownSlots(ctx, client)
			},
		},
		{
			name: "CLUSTER NODES denied", nodes: 2, wantErr: "NOPERM",
			ask: func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
				node.DenyClusterNodes(true)

				return ownSlots(ctx, client)
			},
		},
		{
			name: "a failed SCAN", nodes: 1, want: "[]", wantErr: "the scan of this node failed",
			ask: func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
				node.FailScan()

				keys, _, err := client.Scan(ctx, 0, "*", 10).Result()

				return fmt.Sprint(keys), err
			},
		},
		{
			name: "a held SCAN is not answered", nodes: 1, hold: true, want: "true",
			ask: heldScan,
		},
		{
			name: "a hand over ends the connection of one later page", nodes: 1, want: "true false",
			ask: handedOverPage,
		},
		{
			name: "a redirected later page", nodes: 1, want: "MOVED 1 h:1",
			ask: func(ctx context.Context, node *admintest.Stub, client *redis.Client) (string, error) {
				node.RedirectPages("MOVED 1 h:1")

				_, _, err := client.SScan(ctx, setKey, 2, "", 2).Result()

				return err.Error(), nil
			},
		},
		{
			name: "keys are paged after a hand over", nodes: 1, want: "2 2 1 0",
			ask: pagedKeys,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			node := admintest.StartStubCluster(t, tt.nodes)[0]

			client := redis.NewClient(&redis.Options{Addr: node.Addr(), MaxRetries: -1})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			if tt.hold {
				node.HoldScan(t) // on the case: its stub waits for the held command when it closes
			}

			got, err := tt.ask(t.Context(), node, client)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}
