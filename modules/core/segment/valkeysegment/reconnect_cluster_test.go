package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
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

const shardCount = 3

// shardRig is a cluster of three shards (one stub each, no replicas) whose nodes are in memory: a bubble of synctest
// can run it. The first shard can be made to open its connections slowly.
type shardRig struct {
	stubs  [shardCount]*stubServer
	addrs  [shardCount]string
	slow   atomic.Bool  // the dial of the first shard takes handshake
	refuse atomic.Int64 // the number of dials of the first shard, while slow, that fail at once
	dials  [shardCount]atomic.Int64
	client valkey.Client
	opt    *valkey.ClientOption
	names  [shardCount]string // one segment on each shard
}

func newShardRig(tb testing.TB, handshake time.Duration) *shardRig {
	tb.Helper()

	rig := &shardRig{}

	var ranges strings.Builder

	_, _ = ranges.WriteString("*" + strconv.Itoa(shardCount) + "\r\n")

	const slots = 16384

	for i := range rig.stubs {
		rig.stubs[i] = newInMemoryStubServer(tb)
		rig.addrs[i] = "10.0.0." + strconv.Itoa(i+1) + ":6379"
		first, last := i*slots/shardCount, (i+1)*slots/shardCount-1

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
			for i, want := range rig.addrs {
				if addr != want {
					continue
				}

				rig.dials[i].Add(1)

				if i == 0 && rig.slow.Load() {
					if rig.refuse.Add(-1) >= 0 {
						return nil, fmt.Errorf("dial %s: %w", addr, net.ErrClosed)
					}

					select {
					case <-time.After(handshake):
					case <-ctx.Done():
						return nil, fmt.Errorf("handshake: %w", ctx.Err())
					}
				}

				return rig.stubs[i].dialInMemory(ctx)
			}

			return nil, fmt.Errorf("dial %s: %w", addr, net.ErrClosed)
		},
	}

	client, err := valkey.NewClient(*rig.opt)
	require.NoError(tb, err)

	rig.client = client

	// one segment name for the slots of each shard
	builder := client.B()

	for i := 0; ; i++ {
		name := "s" + strconv.Itoa(i)
		cmd := builder.Exists().Key("seg:{" + name + "}").Build()
		slot := int(cmd.Slot())

		shard := 0
		for slot > (shard+1)*slots/shardCount-1 {
			shard++
		}

		if rig.names[shard] == "" {
			rig.names[shard] = name
		}

		if rig.names[0] != "" && rig.names[1] != "" && rig.names[2] != "" {
			break
		}
	}

	for i, name := range rig.names {
		rig.stubs[i].setMembers("seg:{"+name+"}", idAlice)
	}

	return rig
}

// close closes the client and lets the delayed refresh of its topology (valkey-go sleeps a second at most before it)
// run out on the clock of the bubble, so that no goroutine outlives the test.
func (r *shardRig) close() {
	r.client.Close()
	time.Sleep(5 * time.Second)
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
		{name: "a node with no port: " + waits, init: true, slots: "*1\r\n*3\r\n:0\r\n:1\r\n*1\r\n$1\r\nh\r\n", want: held},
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
					_ = prov.Contains(t.Context(), []segment.Lookup{lk(rig.names[0], idAlice), lk(rig.names[1], idAlice)})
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
