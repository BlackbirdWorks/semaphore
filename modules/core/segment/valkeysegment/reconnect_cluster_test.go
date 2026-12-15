package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	shardCount   = 3
	clusterSlots = 16384
)

// slotsOfRig is the reply of CLUSTER SLOTS of the shards of the rig, as the array of count entries (the last of them
// is left for the caller to write).
func slotsOfRig(count int) string {
	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(count) + "\r\n")

	for i := range shardCount {
		first, last := i*clusterSlots/shardCount, (i+1)*clusterSlots/shardCount-1

		_, _ = out.WriteString("*3\r\n:" + strconv.Itoa(first) + "\r\n:" + strconv.Itoa(last) + "\r\n")
		_, _ = out.WriteString("*4\r\n$8\r\n10.0.0." + strconv.Itoa(i+1) + "\r\n:6379\r\n$2\r\nid\r\n*0\r\n")
	}

	return out.String()
}

// shardRig is a cluster of three shards (one stub each, no replicas) whose nodes are in memory: a bubble of synctest
// can run it. The first shard can be made to open its connections slowly.
type shardRig struct {
	stubs  [shardCount]*stubServer
	client valkey.Client
	opt    *valkey.ClientOption
	addrs  [shardCount]string
	names  [shardCount]string // one segment on each shard
	dials  [shardCount]atomic.Int64
	slow   atomic.Bool  // the dial of the first shard takes handshake
	refuse atomic.Int64 // the number of dials of the first shard, while slow, that fail at once
}

func newShardRig(tb testing.TB, handshake time.Duration) *shardRig {
	tb.Helper()

	rig := &shardRig{}

	var ranges strings.Builder

	_, _ = ranges.WriteString("*" + strconv.Itoa(shardCount) + "\r\n")

	for i := range rig.stubs {
		rig.stubs[i] = newInMemoryStubServer(tb)
		rig.addrs[i] = "10.0.0." + strconv.Itoa(i+1) + ":6379"
		first, last := i*clusterSlots/shardCount, (i+1)*clusterSlots/shardCount-1

		_, _ = ranges.WriteString("*3\r\n:" + strconv.Itoa(first) + "\r\n:" + strconv.Itoa(last) + "\r\n")
		_, _ = ranges.WriteString("*4\r\n$8\r\n10.0.0." + strconv.Itoa(i+1) + "\r\n:6379\r\n$2\r\nid\r\n*0\r\n")
	}

	for _, stub := range rig.stubs {
		stub.mu.Lock()
		stub.slots = ranges.String()
		stub.mu.Unlock()
	}

	rig.opt = &valkey.ClientOption{
		InitAddress:       []string{rig.addrs[0]},
		DisableCache:      true,
		DisableRetry:      true,
		PipelineMultiplex: -1,
		DialCtxFn: func(ctx context.Context, addr string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
			return rig.dial(ctx, addr, handshake)
		},
	}

	client, err := valkey.NewClient(*rig.opt)
	require.NoError(tb, err)

	rig.client = client

	rig.nameShards()

	for i, name := range rig.names {
		rig.stubs[i].setMembers("seg:{"+name+"}", idAlice)
	}

	return rig
}

// close closes the client and lets the delayed refreshes of its topology run out on the clock of the bubble, so that
// no goroutine outlives the test. valkey-go sleeps up to 5 s before a refresh and a refresh that fails can ask for the
// next one, so one wait of two delays left a refresh asleep in about one run in two thousand: the wait covers five.
func (r *shardRig) close() {
	r.client.Close()

	for range 5 {
		time.Sleep(6 * time.Second)
	}
}

// dial opens the connection to a node: in memory, and on the first shard slowly (or not at all) when it is told to.
func (r *shardRig) dial(ctx context.Context, addr string, handshake time.Duration) (net.Conn, error) {
	shard := slices.Index(r.addrs[:], addr)
	if shard < 0 {
		return nil, fmt.Errorf("dial %s: %w", addr, net.ErrClosed)
	}

	r.dials[shard].Add(1)

	if shard == 0 && r.slow.Load() {
		if r.refuse.Add(-1) >= 0 {
			return nil, fmt.Errorf("dial %s: %w", addr, net.ErrClosed)
		}

		select {
		case <-time.After(handshake):
		case <-ctx.Done():
			return nil, fmt.Errorf("handshake: %w", ctx.Err())
		}
	}

	return r.stubs[shard].dialInMemory(ctx)
}

// nameShards finds one segment name for the slots of each shard.
func (r *shardRig) nameShards() {
	builder := r.client.B()

	for i := 0; slices.Contains(r.names[:], ""); i++ {
		name := "s" + strconv.Itoa(i)
		cmd := builder.Exists().Key("seg:{" + name + "}").Build()
		slot := int(cmd.Slot())

		shard := 0
		for slot > (shard+1)*clusterSlots/shardCount-1 {
			shard++
		}

		if r.names[shard] == "" {
			r.names[shard] = name
		}
	}
}

func (r *shardRig) options(timeout time.Duration) *valkeysegment.Options {
	segs := map[string]valkeysegment.SegmentOptions{}
	for _, name := range r.names {
		segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}"}
	}

	return &valkeysegment.Options{
		MissingKey: valkeysegment.MissingUnknown, Timeout: timeout, ConnectTimeout: time.Minute, Segments: segs,
		Atomic: new(false),
	}
}

// A cluster whose first shard loses its connection and opens it slowly: the lookups of the other shards are answered
// at once and never wait for the reconnect, the lookups of the shard itself wait and end at their own timeout, and
// the shard comes back when the handshake ends.
func TestProvider_Contains_AReconnectHoldsOnlyTheCallsOfItsShard(t *testing.T) {
	t.Parallel()

	const (
		bound     = 10 * time.Millisecond
		handshake = 5 * bound
	)

	type want struct {
		state segment.State
		slow  bool // the call took its whole bound
	}

	tests := []struct {
		name  string
		shard int
		want  want
	}{
		{name: "the cut shard waits for its bound", shard: 0, want: want{state: segment.Unknown, slow: true}},
		{name: "the second shard answers at once", shard: 1, want: want{state: segment.Member}},
		{name: "the third shard answers at once", shard: 2, want: want{state: segment.Member}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newShardRig(t, handshake)
				defer rig.close()

				prov, err := valkeysegment.New(rig.client, rig.options(bound))
				require.NoError(t, err)
				require.NoError(t, prov.Init(t.Context()))

				ask := func(shard int) ([]segment.Lookup, time.Duration) {
					lookups := []segment.Lookup{lk(rig.names[shard], idAlice)}
					started := time.Now()
					_ = prov.Contains(t.Context(), lookups)

					return lookups, time.Since(started)
				}

				for shard := range rig.names {
					got, _ := ask(shard)
					require.Equal(t, segment.Member, got[0].State, "the cluster is warm")
				}

				rig.stubs[0].Fail() // the store drops the connection of the first shard
				ask(0)
				rig.stubs[0].Heal()
				rig.slow.Store(true)

				ask(0) // the second failure in a row starts the reconnect, which takes handshake

				got, took := ask(tt.shard)

				assert.Equal(t, tt.want, want{state: got[0].State, slow: took >= bound})

				time.Sleep(2 * handshake)

				back, _ := ask(0)
				assert.Equal(t, segment.Member, back[0].State, "the first shard comes back")

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}

// A reconnect keeps holding the calls of the shard that still refuses it and lets go of the shards that answered
// meanwhile: a call that asked two shards starts it for both, and the first try that fails for one narrows it. And
// when the shards are not known (the provider was never initialised) every call waits, as it did before the shards.
func TestProvider_Contains_AReconnectIsNarrowedToTheShardsThatFail(t *testing.T) {
	t.Parallel()

	const (
		bound     = 10 * time.Millisecond
		handshake = 5 * bound
	)

	type want struct {
		state segment.State
		slow  bool
	}

	const (
		node      = "*4\r\n$8\r\n10.0.0.1\r\n:6379\r\n$2\r\nid\r\n*0\r\n"
		waits     = "the shards are not known: every call waits"
		frontOnly = "*1\r\n*3\r\n:0\r\n:5460\r\n" + node // the slots of the other shards have no shard
	)

	// the three shards of the rig, then one more range: a reply that lists a slot twice or outside the cluster is not
	// read, whatever else it says (a table that takes the first range of a slot would let the second shard go on)
	withExtra := func(from, last string) string {
		return slotsOfRig(shardCount+1) + "*3\r\n:" + from + "\r\n:" + last + "\r\n" + node
	}

	held := want{state: segment.Unknown, slow: true}

	tests := []struct {
		name  string
		slots string // the reply to CLUSTER SLOTS that Init reads, empty for the one of the rig
		init  bool
		want  want
	}{
		{name: "known shards: the shard that answered is let go", init: true, want: want{state: segment.Member}},
		{name: "no Init: " + waits, want: held},
		{name: "a hole in the slots: " + waits, init: true, slots: frontOnly, want: held},
		{name: "a range with too few parts: " + waits, init: true, slots: "*1\r\n*2\r\n:0\r\n:1\r\n", want: held},
		{
			name: "a range that is no numbers: " + waits, init: true,
			slots: "*1\r\n*3\r\n$1\r\na\r\n:1\r\n*2\r\n$1\r\nh\r\n:1\r\n", want: held,
		},
		{
			name: "a node with no port: " + waits, init: true,
			slots: "*1\r\n*3\r\n:0\r\n:1\r\n*1\r\n$1\r\nh\r\n", want: held,
		},
		{name: "a slot listed twice: " + waits, init: true, slots: withExtra("5461", "10921"), want: held},
		{name: "a slot below zero: " + waits, init: true, slots: withExtra("-5", "-1"), want: held},
		{name: "a slot past the last: " + waits, init: true, slots: withExtra("16384", "16390"), want: held},
		{name: "a backwards range: " + waits, init: true, slots: withExtra("20", "10"), want: held},
		{name: "not an array: " + waits, init: true, slots: ":1\r\n", want: held},
		{name: "an error reply: " + waits, init: true, slots: "-ERR no\r\n", want: held},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newShardRig(t, handshake)
				defer rig.close()

				prov, err := valkeysegment.New(rig.client, rig.options(bound))
				require.NoError(t, err)

				if tt.slots != "" {
					for _, stub := range rig.stubs {
						stub.mu.Lock()
						stub.slots = tt.slots
						stub.mu.Unlock()
					}
				}

				if tt.init {
					require.NoError(t, prov.Init(t.Context()))
				}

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

				assert.Equal(t, tt.want, want{state: lookups[0].State, slow: time.Since(started) >= bound})

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}
