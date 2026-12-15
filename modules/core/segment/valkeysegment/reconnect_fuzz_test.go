package valkeysegment_test

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// fuzzRange is one range of a reply of CLUSTER SLOTS: its first and last slot and the node (one of three) that has it.
type fuzzRange struct {
	from, last int64
	node       uint8
}

// FuzzProvider_ReconnectHoldFollowsTheReply holds the calls back by the shards of the reply of CLUSTER SLOTS, whatever
// the reply says. The answer of a lookup is a Member or Unknown and never a wrong one. A call goes on at once while a
// reconnect of another shard runs only when the reply is a whole table (every range inside the cluster, no slot twice)
// that gives both slots of the test a shard, and different ones; in every other case the call waits, as it does when
// the shards are not known.
func FuzzProvider_ReconnectHoldFollowsTheReply(f *testing.F) {
	for _, seed := range [][9]int64{
		{0, 5460, 0, 5461, 10921, 1, 10922, 16383, 2}, // the cluster of the rig
		{0, 16383, 0, 0, 0, 1, 0, 0, 2},               // every slot twice
		{-1, 5460, 0, 5461, 10921, 1, 10922, 16383, 2},
		{0, 5460, 0, 5461, 10921, 0, 10922, 16383, 0}, // one node has all the slots
		{5460, 0, 0, 5461, 10921, 1, 10922, 16383, 2},
		{0, 100, 0, 200, 300, 1, 400, 500, 2}, // holes
	} {
		f.Add(seed[0], seed[1], uint8(seed[2]), seed[3], seed[4], uint8(seed[5]), seed[6], seed[7], uint8(seed[8]))
	}

	f.Fuzz(func(t *testing.T, from0, last0 int64, node0 uint8, from1, last1 int64, node1 uint8,
		from2, last2 int64, node2 uint8,
	) {
		ranges := []fuzzRange{{from0, last0, node0 % 3}, {from1, last1, node1 % 3}, {from2, last2, node2 % 3}}

		reply := "*" + strconv.Itoa(len(ranges)) + "\r\n"
		for _, rng := range ranges {
			reply += "*3\r\n:" + strconv.FormatInt(rng.from, 10) + "\r\n:" + strconv.FormatInt(rng.last, 10) + "\r\n" +
				"*4\r\n$8\r\n10.0.0." + strconv.Itoa(int(rng.node)+1) + "\r\n:6379\r\n$2\r\nid\r\n*0\r\n"
		}

		synctest.Test(t, func(t *testing.T) {
			const (
				bound     = 10 * time.Millisecond
				handshake = 5 * bound
			)

			rig := newShardRig(t, handshake)
			defer rig.close()

			for _, stub := range rig.stubs {
				stub.mu.Lock()
				stub.slots = reply
				stub.mu.Unlock()
			}

			prov, err := valkeysegment.New(rig.client, rig.options(bound))
			require.NoError(t, err)
			require.NoError(t, prov.Init(t.Context()))

			both := func() {
				pair := []segment.Lookup{lk(rig.names[0], idAlice), lk(rig.names[1], idAlice)}
				_ = prov.Contains(t.Context(), pair)
			}

			both()
			rig.stubs[0].Fail()
			both()
			rig.stubs[0].Heal()
			rig.slow.Store(true)
			rig.refuse.Store(3)

			both()
			both() // the failures in a row start the reconnect, whose first try is refused for the first shard
			synctest.Wait()

			lookups := []segment.Lookup{lk(rig.names[1], idAlice)}
			started := time.Now()
			_ = prov.Contains(t.Context(), lookups)
			waited := time.Since(started) >= bound

			assert.Equal(t, !letGo(rig, ranges), waited)
			assert.Contains(t, []segment.State{segment.Member, segment.Unknown}, lookups[0].State)

			require.NoError(t, prov.Shutdown(context.Background()))
		})
	})
}

// letGo is whether the second shard of the rig goes on while the first one reconnects: the reply is a whole table and
// names a node for each of the two slots, and not the same one.
func letGo(rig *shardRig, ranges []fuzzRange) bool {
	taken := map[int64]bool{}

	for _, rng := range ranges {
		if rng.from < 0 || rng.last >= clusterSlots || rng.from > rng.last {
			return false
		}

		for slot := rng.from; slot <= rng.last; slot++ {
			if taken[slot] {
				return false
			}

			taken[slot] = true
		}
	}

	nodeOf := func(name string) (uint8, bool) {
		cmd := rig.client.B().Exists().Key("seg:{" + name + "}").Build()
		slot := int64(cmd.Slot())

		for _, rng := range ranges {
			if slot >= rng.from && slot <= rng.last {
				return rng.node, true
			}
		}

		return 0, false
	}

	first, okFirst := nodeOf(rig.names[0])
	second, okSecond := nodeOf(rig.names[1])

	return okFirst && okSecond && first != second
}
