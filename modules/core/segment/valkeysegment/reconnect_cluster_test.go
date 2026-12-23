package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	shardCount   = 3
	clusterSlots = 16384
)

// lazyRefreshMax is the longest sleep before a delayed refresh of the topology of valkey-go for a cluster of fewer
// than 100 nodes: clusterRefreshAutoMaxDelay in cluster.go of valkey-go v1.0.80 is one second, and DelayDo in
// singleflight.go sleeps for a random part of it.
const lazyRefreshMax = time.Second

// shardRig is a cluster of three shards (one stub each, no replicas) whose nodes are in memory: a bubble of synctest
// can run it. The first shard can be made to open its connections slowly.
type shardRig struct {
	stubs     [shardCount]*stubServer
	client    valkey.Client
	opt       *valkey.ClientOption
	once      atomic.Pointer[string]
	addrs     [shardCount]string
	names     [shardCount]string
	dials     [shardCount]atomic.Int64
	handshake time.Duration
	refuse    atomic.Int64
	slow      atomic.Bool
}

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

func newShardRig(tb testing.TB, handshake time.Duration) *shardRig {
	tb.Helper()

	rig := &shardRig{handshake: handshake}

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
		stub.slotsOnce = &rig.once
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

// close ends the client with no goroutine of valkey-go left in the bubble, which a bubble cannot outlive (the root
// function returns and a goroutine that sleeps is a deadlock).
//
// The cause of the goroutines that were left: valkey-go refreshes its topology after the sleep of DelayDo whenever a
// connection breaks or a dial fails (the close hook set in cluster.go, NewClient, calls lazyRefresh), and that refresh
// asks the broken connection for CLUSTER SLOTS, which dials it again through the rig. A dial that the rig refuses (or
// that a cancelled context ends) breaks the connection again and starts the next delayed refresh, so after the
// reconnect of a row the refreshes follow each other for as long as dials fail: the first dials fail by the rig's
// own doing, and the refresh that holds the last of them can sleep for up to lazyRefreshMax after the row's last
// wait, or after the wait that followed Close. A wire that Close closes does not start one (a close hook fires only
// for an error other than ErrClosing, mux.go of valkey-go: setCloseHookOnWire).
//
// So the rig stops what makes a dial fail, and lets the refreshes run out while the connections are open: with every
// dial answered at once, a refresh that is already asleep, or that a dial in flight fails and starts, ends in one
// that succeeds and starts none, so the wait of one handshake, at most the connect timeout of the dialer (the dial
// in flight) and one longest sleep (the refresh that it starts) is the end of them all. Then the client is closed,
// with nothing in flight.
func (r *shardRig) close() {
	r.slow.Store(false)
	r.refuse.Store(0)

	for _, stub := range r.stubs {
		stub.Heal()
	}

	synctest.Wait()
	time.Sleep(min(r.handshake, valkey.DefaultDialTimeout) + lazyRefreshMax)
	synctest.Wait()

	r.client.Close()

	synctest.Wait()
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

		// a connect that nobody ends still ends at the connect timeout of the dialer (a refresh of valkey-go dials
		// under a context that has no end)
		timeout := time.NewTimer(valkey.DefaultDialTimeout)
		defer timeout.Stop()

		select {
		case <-time.After(handshake):
		case <-timeout.C:
			return nil, fmt.Errorf("handshake: %w", context.DeadlineExceeded)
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
					//nolint:errcheck // test checks state or concurrency; return error not under test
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

				// The reply is the answer of one CLUSTER SLOTS, the one of Init, and the cluster is the rig again after
				// it: valkey-go reads the same command to build its own table, and a table that a refresh of its own
				// changed closes the connections it drops 5 s later on a sleep that the bubble cannot outlive
				// (cluster.go of valkey-go v1.0.80, _refresh: removes).
				if tt.slots != "" {
					rig.once.Store(&tt.slots)
				}

				if tt.init {
					require.NoError(t, prov.Init(t.Context()))
				}

				both := func() {
					pair := []segment.Lookup{lk(rig.names[0], idAlice), lk(rig.names[1], idAlice)}
					//nolint:errcheck // test checks state or concurrency; return error not under test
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
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups)

				assert.Equal(t, tt.want, want{state: lookups[0].State, slow: time.Since(started) >= bound})

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}

// nameOnFirstShard finds a segment name that sorts before every name of the rig, with its key on the first shard: the
// first probe of the provider, which the try of the transaction sends, is then on the shard that reconnects.
func (r *shardRig) nameOnFirstShard() string {
	builder := r.client.B()

	for i := 0; ; i++ {
		name := "a" + strconv.Itoa(i)
		cmd := builder.Exists().Key("seg:{" + name + "}").Build()
		slot := int(cmd.Slot())

		if slot <= clusterSlots/shardCount-1 {
			return name
		}
	}
}

// The try of the transaction (the background call that finds out whether the user may run MULTI again) is held back as
// every other call is while the shard of its key opens its connection again, and a try that the wait of the
// timeout does not let go on ends with no answer of the store: the schedule stays as it was, so the next call tries
// again at once. A try that went on would join the dial under its own short timeout, lose it, and count as a refusal
// that pushes the next try out.
func TestProvider_TransactionTry_WaitsForTheReconnectOfItsShard(t *testing.T) {
	t.Parallel()

	const (
		bound     = 10 * time.Millisecond
		handshake = 5 * bound
	)

	synctest.Test(t, func(t *testing.T) {
		rig := newShardRig(t, handshake)
		defer rig.close()

		first := rig.nameOnFirstShard()
		opts := rig.options(bound)
		opts.Atomic = nil
		opts.Segments[first] = valkeysegment.SegmentOptions{Key: "seg:{" + first + "}"}

		clk := &stepClock{}
		clk.at(0)

		opts.Now = clk.Now

		for _, stub := range rig.stubs {
			stub.refuseWith(cmdMULTI, replyNoPermMulti)
		}

		rig.stubs[0].setMembers("seg:{"+first+"}", idAlice)

		prov, err := valkeysegment.New(rig.client, opts)
		require.NoError(t, err)
		require.NoError(t, prov.Init(t.Context()))

		ask := func(name string) segment.State {
			lookups := []segment.Lookup{lk(name, idAlice)}
			//nolint:errcheck // test checks state or concurrency; return error not under test
			_ = prov.Contains(t.Context(), lookups)

			return lookups[0].State
		}

		_ = ask(rig.names[1]) // the store denies MULTI: the transaction goes off

		require.False(t, prov.Status().Transaction, "the denial turned the transaction off")

		for _, stub := range rig.stubs {
			stub.refuse("") // the permission is granted
		}

		rig.stubs[0].Fail()

		_ = ask(first)

		rig.stubs[0].Heal()
		rig.slow.Store(true)

		_ = ask(first)
		_ = ask(first) // the failures in a row start the reconnect of the first shard, which takes handshake

		synctest.Wait()

		clk.at(time.Minute) // the time of the first try has come, and a call of another shard claims it

		assert.Equal(t, segment.Member, ask(rig.names[1]), "the other shard answers at once")
		synctest.Wait()
		assert.Zero(t, prov.Status().TransactionTries, "the try waits for the reconnect")

		time.Sleep(2 * handshake)
		synctest.Wait()

		assert.Equal(t, uint64(1), prov.Status().TransactionTries, "the wait of the try ended before the reconnect did")
		assert.False(t, prov.Status().Transaction, "no answer of the store: the transaction is as it was")

		assert.Equal(t, segment.Member, ask(rig.names[1]))
		synctest.Wait()

		assert.Equal(
			t,
			uint64(2),
			prov.Status().TransactionTries,
			"the schedule was left as it was: the next call tries",
		)
		assert.True(t, prov.Status().Transaction, "the try ran on the open connection and the transaction is back")

		require.NoError(t, prov.Shutdown(context.Background()))
	})
}

// reconnecting starts the reconnect of the first shard of the rig, which opens its connection after handshake, and
// returns when it runs: the store answers the other shards.
func (r *shardRig) reconnecting(t *testing.T, prov *valkeysegment.Provider) {
	t.Helper()

	both := func() {
		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(t.Context(), []segment.Lookup{lk(r.names[0], idAlice), lk(r.names[1], idAlice)})
	}

	both()
	r.stubs[0].Fail()
	both()
	r.stubs[0].Heal()
	r.slow.Store(true)

	both()
	both() // the failures in a row start the reconnect
	synctest.Wait()
}

// Init of a store that is down ends with the class of the failure, within its timeout, both when nothing waits for a
// connection (the store refuses it) and when a reconnect runs (Init waits for it on the same gate as every call, and
// the end of the timeout is the end of the wait).
func TestProvider_Init_AStoreThatIsDownEndsInItsBound(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Millisecond

	tests := []struct {
		wantErr     error
		name        string
		wantElapsed time.Duration
		reconnect   bool
	}{
		{name: "no reconnect runs: the store refuses", wantErr: valkeysegment.ErrUnavailable},
		{name: "a reconnect runs: the wait ends at the timeout", reconnect: true,
			wantErr: valkeysegment.ErrTimeout, wantElapsed: bound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newShardRig(t, time.Minute)
				defer rig.close()

				prov, err := valkeysegment.New(rig.client, rig.options(bound))
				require.NoError(t, err)

				if tt.reconnect {
					rig.reconnecting(t, prov)
				}

				for _, stub := range rig.stubs {
					stub.Fail() // the store is down, whatever the reconnect does
				}

				started := time.Now()
				err = prov.Init(t.Context())

				require.ErrorIs(t, err, valkeysegment.ErrInit)
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, tt.wantElapsed, time.Since(started))

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}

// Init of a store whose handshake takes longer than the timeout of a lookup and less than the connect timeout opens
// the connection: the dial that Init waits for is the one of the connect timeout, not the one of a lookup.
func TestProvider_Init_ASlowHandshakeSucceeds(t *testing.T) {
	t.Parallel()

	const (
		bound     = 10 * time.Millisecond
		handshake = 5 * bound
	)

	synctest.Test(t, func(t *testing.T) {
		rig := newShardRig(t, handshake)
		defer rig.close()

		prov, err := valkeysegment.New(rig.client, rig.options(bound))
		require.NoError(t, err)

		rig.stubs[0].Fail() // the connection of the first shard breaks, and opens again slowly
		rig.stubs[0].Heal()
		rig.slow.Store(true)
		synctest.Wait()

		require.NoError(t, prov.Init(t.Context()))
		require.NoError(t, prov.Shutdown(context.Background()))
	})
}

// Shutdown while calls of every kind wait for a reconnect lets them all go at once: each ends with the class of the
// shutdown and no goroutine is left (the bubble ends only when none is).
func TestProvider_Shutdown_ReleasesTheCallsThatWaitForAReconnect(t *testing.T) {
	t.Parallel()

	const (
		timeout   = time.Minute
		handshake = 10 * time.Minute
	)

	calls := []struct {
		call func(ctx context.Context, prov *valkeysegment.Provider, rig *shardRig) error
		name string
	}{
		{name: "Contains", call: func(ctx context.Context, prov *valkeysegment.Provider, rig *shardRig) error {
			return prov.Contains(ctx, []segment.Lookup{lk(rig.names[0], idAlice)})
		}},
		{name: "Exists", call: func(ctx context.Context, prov *valkeysegment.Provider, rig *shardRig) error {
			_, err := prov.Exists(ctx, []string{rig.names[0]})
			if err != nil {
				return fmt.Errorf("exists: %w", err)
			}

			return nil
		}},
		{name: "Init", call: func(ctx context.Context, prov *valkeysegment.Provider, _ *shardRig) error {
			return prov.Init(ctx)
		}},
	}

	synctest.Test(t, func(t *testing.T) {
		rig := newShardRig(t, handshake)
		defer rig.close()

		opts := rig.options(timeout)
		opts.ConnectTimeout = time.Hour // the reconnect outlasts the wait of every call

		prov, err := valkeysegment.New(rig.client, opts)
		require.NoError(t, err)
		require.NoError(t, prov.Init(t.Context()))

		rig.reconnecting(t, prov)

		errs := make([]error, len(calls))
		done := make([]chan struct{}, len(calls))

		for i := range calls {
			done[i] = make(chan struct{})

			go func() {
				defer close(done[i])

				errs[i] = calls[i].call(context.Background(), prov, rig)
			}()
		}

		synctest.Wait() // every call waits on the gate

		for i := range calls {
			select {
			case <-done[i]:
				require.Failf(t, "a call returned before Shutdown", "%s: %v", calls[i].name, errs[i])
			default:
			}
		}

		started := time.Now()

		require.NoError(t, prov.Shutdown(context.Background()))

		for i := range calls {
			<-done[i]
			require.Error(t, errs[i], calls[i].name)
			assert.Truef(t, errors.Is(errs[i], context.Canceled) || errors.Is(errs[i], valkeysegment.ErrClosed),
				"%s ended with the class of the shutdown: %v", calls[i].name, errs[i])
		}

		// A call that the gate holds returns at once. One that found a dial of valkey-go in flight (a refresh of the
		// topology dials under a context that has no end, and every other caller waits for it with no context at
		// all: mux.go, _pipe) waits for that dial, which the connect timeout of the dialer ends.
		assert.LessOrEqual(t, time.Since(started), valkey.DefaultDialTimeout, "all of them returned")
	})
}

// A mixed lookup batch that asks both a healthy shard and a shard that is reopening runs the healthy shard immediately
// and holds only the reopening shard, both directly through the provider and behind the resolver.
func TestProvider_Contains_MixedBatchKeepsHealthyShardDuringReconnect(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Millisecond

	type mixedMode uint8

	const (
		modeProviderRuns mixedMode = iota
		modeResolverRuns
		modeSlowRecovers
		modeCallerCancels
		modeShutdown
	)

	tests := []struct {
		wantErr          error
		name             string
		handshake        time.Duration
		runs             int
		wantHealthy      segment.State
		wantHung         segment.State
		mode             mixedMode
		wantReconnectMin uint64
	}{
		{
			name:             "hung shard reconnecting, provider alone, 200 lookups",
			handshake:        time.Minute,
			runs:             200,
			mode:             modeProviderRuns,
			wantHealthy:      segment.Member,
			wantHung:         segment.Unknown,
			wantErr:          valkeysegment.ErrTimeout,
			wantReconnectMin: 1,
		},
		{
			name:             "hung shard reconnecting behind resolver, 200 lookups",
			handshake:        time.Minute,
			runs:             200,
			mode:             modeResolverRuns,
			wantHealthy:      segment.Member,
			wantHung:         segment.Unknown,
			wantErr:          context.DeadlineExceeded,
			wantReconnectMin: 1,
		},
		{
			name:             "slow shard finishes reconnect within timeout",
			handshake:        bound * 3 / 2,
			runs:             1,
			mode:             modeSlowRecovers,
			wantHealthy:      segment.Member,
			wantHung:         segment.Member,
			wantReconnectMin: 1,
		},
		{
			name:             "caller cancels while waiting on reconnecting shard",
			handshake:        time.Minute,
			runs:             1,
			mode:             modeCallerCancels,
			wantHealthy:      segment.Member,
			wantHung:         segment.Unknown,
			wantErr:          valkeysegment.ErrCanceled,
			wantReconnectMin: 1,
		},
		{
			name:             "shutdown while waiting on reconnecting shard",
			handshake:        time.Minute,
			runs:             1,
			mode:             modeShutdown,
			wantHealthy:      segment.Member,
			wantHung:         segment.Unknown,
			wantErr:          context.Canceled,
			wantReconnectMin: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newShardRig(t, tt.handshake)
				defer rig.close()

				prov, err := valkeysegment.New(rig.client, rig.options(bound))
				require.NoError(t, err)
				require.NoError(t, prov.Init(t.Context()))

				rig.reconnecting(t, prov)

				mixed := func() []segment.Lookup {
					return []segment.Lookup{lk(rig.names[1], idAlice), lk(rig.names[0], idAlice)}
				}

				switch tt.mode {
				case modeProviderRuns:
					runMixedProviderRuns(t, prov, mixed, tt.runs, tt.wantHealthy, tt.wantHung, tt.wantErr)
				case modeResolverRuns:
					runMixedResolverRuns(t, prov, bound, mixed, tt.runs, tt.wantHealthy, tt.wantHung, tt.wantErr)
				case modeSlowRecovers:
					time.Sleep(bound)

					lookups := mixed()
					require.NoError(t, prov.Contains(t.Context(), lookups))
					assert.Equal(t, tt.wantHealthy, lookups[0].State)
					assert.Equal(t, tt.wantHung, lookups[1].State)
					assert.GreaterOrEqual(t, prov.Reconnects().Started, tt.wantReconnectMin)
					require.NoError(t, prov.Shutdown(context.Background()))

					return
				case modeCallerCancels:
					runMixedCancelCase(t, prov, bound, mixed, tt.wantHealthy, tt.wantHung, tt.wantErr)
				case modeShutdown:
					runMixedShutdownCase(t, prov, mixed, tt.wantHealthy, tt.wantHung, tt.wantErr)
				}

				assert.GreaterOrEqual(t, prov.Reconnects().Started, tt.wantReconnectMin)
			})
		})
	}
}

func runMixedProviderRuns(
	t *testing.T,
	prov *valkeysegment.Provider,
	mixed func() []segment.Lookup,
	runs int,
	wantHealthy, wantHung segment.State,
	wantErr error,
) {
	t.Helper()

	healthyOK, hungUnknown := 0, 0

	for range runs {
		lookups := mixed()
		callErr := prov.Contains(t.Context(), lookups)

		if lookups[0].State == wantHealthy {
			healthyOK++
		}

		if lookups[1].State == wantHung {
			hungUnknown++
		}

		require.ErrorIs(t, callErr, wantErr)
	}

	assert.Equal(t, runs, healthyOK)
	assert.Equal(t, runs, hungUnknown)
	require.NoError(t, prov.Shutdown(context.Background()))
}

func runMixedResolverRuns(
	t *testing.T,
	prov *valkeysegment.Provider,
	bound time.Duration,
	mixed func() []segment.Lookup,
	runs int,
	wantHealthy, wantHung segment.State,
	wantErr error,
) {
	t.Helper()

	res, resErr := resolver.New(prov, &resolver.Options{
		CallTimeout: bound,
		Default:     resolver.SegmentOptions{NoCache: true, NoBreaker: true},
	})
	require.NoError(t, resErr)

	healthyOK, hungUnknown := 0, 0

	for range runs {
		lookups := mixed()
		callErr := res.Contains(t.Context(), lookups)

		if lookups[0].State == wantHealthy {
			healthyOK++
		}

		if lookups[1].State == wantHung {
			hungUnknown++
		}

		require.ErrorIs(t, callErr, wantErr)
		require.NotErrorIs(t, callErr, resolver.ErrWaiting)
		require.NotErrorIs(t, callErr, resolver.ErrOverdue)
	}

	assert.Equal(t, runs, healthyOK)
	assert.Equal(t, runs, hungUnknown)
	assert.Equal(t, 0, res.Status().Overdue)
	require.NoError(t, res.Shutdown(context.Background()))
}

func runMixedCancelCase(
	t *testing.T,
	prov *valkeysegment.Provider,
	bound time.Duration,
	mixed func() []segment.Lookup,
	wantHealthy, wantHung segment.State,
	wantErr error,
) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	lookups := mixed()

	var (
		wg      sync.WaitGroup
		callErr error
	)

	wg.Go(func() { callErr = prov.Contains(ctx, lookups) })
	synctest.Wait()

	time.Sleep(bound / 4)
	cancel()
	wg.Wait()

	require.ErrorIs(t, callErr, wantErr)
	assert.Equal(t, wantHealthy, lookups[0].State)
	assert.Equal(t, wantHung, lookups[1].State)
	require.NoError(t, prov.Shutdown(context.Background()))
}

func runMixedShutdownCase(
	t *testing.T,
	prov *valkeysegment.Provider,
	mixed func() []segment.Lookup,
	wantHealthy, wantHung segment.State,
	wantErr error,
) {
	t.Helper()

	lookups := mixed()

	var (
		wg      sync.WaitGroup
		callErr error
	)

	wg.Go(func() { callErr = prov.Contains(t.Context(), lookups) })
	synctest.Wait()

	require.NoError(t, prov.Shutdown(context.Background()))
	wg.Wait()

	require.ErrorIs(t, callErr, wantErr)
	assert.Equal(t, wantHealthy, lookups[0].State)
	assert.Equal(t, wantHung, lookups[1].State)
}

// Per-shard cluster dispatch keeps returning healthy shard answers at the lookup deadline even when a short
// ConnectTimeout cycles through reviveGap (where valkey-go dials a hung shard without honoring the call context),
// both with and without breakers and with Atomic disabled.
func TestProvider_Contains_ClusterShardBlockedReturnsHealthyAtDeadline(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Millisecond

	type blockedCase struct {
		atomic       *bool
		name         string
		connectBound time.Duration
		runs         int
		noBreaker    bool
		narrowOnly   bool
	}

	tests := []blockedCase{
		{
			name:         "short ConnectTimeout cycles through reviveGap behind resolver, breakers on, 200 lookups",
			connectBound: 50 * time.Millisecond,
			runs:         200,
		},
		{
			name:         "short ConnectTimeout cycles through reviveGap behind resolver, no breaker, 200 lookups",
			connectBound: 50 * time.Millisecond,
			runs:         200,
			noBreaker:    true,
		},
		{
			name:         "non-atomic cluster with hung shard, 200 lookups",
			connectBound: 50 * time.Millisecond,
			runs:         200,
			atomic:       new(false),
			noBreaker:    true,
		},
		{
			name:         "reconnect covering healthy and hung shards narrows healthy shard immediately",
			connectBound: time.Minute,
			narrowOnly:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				if tt.narrowOnly {
					runReconnectNarrowingCase(t, bound, tt.connectBound)

					return
				}

				runBlockedShardLoop(t, bound, tt.connectBound, tt.runs, tt.atomic, tt.noBreaker)
			})
		})
	}
}

func runBlockedShardLoop(
	t *testing.T,
	bound, connectBound time.Duration,
	runs int,
	useAtomic *bool,
	noBreaker bool,
) {
	t.Helper()

	rig := newShardRig(t, time.Minute)
	defer rig.close()

	opts := rig.options(bound)
	opts.ConnectTimeout = connectBound
	opts.Atomic = useAtomic

	prov, err := valkeysegment.New(rig.client, opts)
	require.NoError(t, err)
	require.NoError(t, prov.Init(t.Context()))

	rig.reconnecting(t, prov)

	res, err := resolver.New(prov, &resolver.Options{
		CallTimeout: bound,
		MaxOverdue:  resolver.DefaultMaxOverdue,
		Default: resolver.SegmentOptions{
			NoCache:         true,
			NoBreaker:       noBreaker,
			BreakerFailures: 5,
			BreakerCooldown: time.Minute,
		},
	})
	require.NoError(t, err)

	healthyOK := 0
	hungUnknown := 0

	for range runs {
		lookups := []segment.Lookup{lk(rig.names[1], idAlice), lk(rig.names[0], idAlice)}
		callErr := res.Contains(t.Context(), lookups)

		if lookups[0].State == segment.Member {
			healthyOK++
		}

		if lookups[1].State == segment.Unknown {
			hungUnknown++
		}

		if callErr != nil {
			require.NotErrorIs(t, callErr, resolver.ErrWaiting)
			require.NotErrorIs(t, callErr, resolver.ErrOverdue)
		}
	}

	assert.Equal(t, runs, healthyOK, "healthy shard answered every lookup")
	assert.Equal(t, runs, hungUnknown, "hung shard stayed unknown every lookup")

	status := res.Status()
	assert.Equal(t, 0, status.Overdue)

	if !noBreaker {
		assert.Equal(t, resolver.BreakerClosed, status.Segments[rig.names[1]].Breaker)
		assert.Zero(t, status.Segments[rig.names[1]].Failures)
		assert.Equal(t, resolver.BreakerOpen, status.Segments[rig.names[0]].Breaker)
	}

	require.NoError(t, res.Shutdown(context.Background()))
}

func runReconnectNarrowingCase(t *testing.T, bound, connectBound time.Duration) {
	t.Helper()

	rig := newShardRig(t, time.Minute)
	defer rig.close()

	opts := rig.options(bound)
	opts.ConnectTimeout = connectBound

	prov, err := valkeysegment.New(rig.client, opts)
	require.NoError(t, err)
	require.NoError(t, prov.Init(t.Context()))

	both := func() []segment.Lookup {
		return []segment.Lookup{lk(rig.names[0], idAlice), lk(rig.names[1], idAlice)}
	}

	// Warm both shards, then fail both so the reconnect initially covers shard 0 and shard 1.
	require.NoError(t, prov.Contains(t.Context(), both()))
	rig.stubs[0].Fail()
	rig.stubs[1].Fail()
	//nolint:errcheck // test triggers reconnect on both failed shards
	_ = prov.Contains(t.Context(), both())

	rig.stubs[0].Heal()
	rig.stubs[1].Heal()
	rig.slow.Store(true)

	// Two failures in a row start the reconnect covering both shards.
	//nolint:errcheck // test triggers reconnect on both failed shards
	_ = prov.Contains(t.Context(), both())
	//nolint:errcheck // test triggers reconnect on both failed shards
	_ = prov.Contains(t.Context(), both())

	synctest.Wait()

	require.GreaterOrEqual(t, prov.Reconnects().Started, uint64(1))

	// Shard 1 answers while shard 0's reconnect is still blocked; narrowGroup removes shard 1 from run.down.
	healthy := []segment.Lookup{lk(rig.names[1], idAlice)}
	require.NoError(t, prov.Contains(t.Context(), healthy))
	assert.Equal(t, segment.Member, healthy[0].State)

	require.NoError(t, prov.Shutdown(context.Background()))
}

// Exercises edge cases of cluster reconnect splitting: unconfigured/oversized lookups, canceled caller context on the
// held subset, and calls that target only healthy shards while another shard reconnects.
func TestProvider_Contains_ReconnectSplitEdgeCases(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Millisecond

	synctest.Test(t, func(t *testing.T) {
		rig := newShardRig(t, time.Minute)
		defer rig.close()

		opts := rig.options(bound)
		opts.MaxIDBytes = 10

		prov, err := valkeysegment.New(rig.client, opts)
		require.NoError(t, err)
		require.NoError(t, prov.Init(t.Context()))

		// Trigger reconnect using a batch that also includes an unconfigured segment and an oversized id.
		rig.stubs[0].Fail()
		mixedBad := []segment.Lookup{
			lk(rig.names[0], idAlice),
			lk("missing-seg", idAlice),
			lk(rig.names[1], "this-id-is-too-long"),
		}
		//nolint:errcheck // test triggers failure streak
		_ = prov.Contains(t.Context(), mixedBad)

		rig.stubs[0].Heal()
		rig.slow.Store(true)
		//nolint:errcheck // test starts reconnect
		_ = prov.Contains(t.Context(), mixedBad)
		//nolint:errcheck // test starts reconnect
		_ = prov.Contains(t.Context(), mixedBad)

		synctest.Wait()

		// Healthy-only lookup hits splitHeld with heldSteps == 0 and returns immediately.
		healthyOnly := []segment.Lookup{lk(rig.names[1], idAlice)}
		require.NoError(t, prov.Contains(t.Context(), healthyOnly))
		assert.Equal(t, segment.Member, healthyOnly[0].State)

		// Mixed batch with pre-canceled context returns canceled error cleanly.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		canceled := []segment.Lookup{lk(rig.names[1], idAlice), lk(rig.names[0], idAlice)}
		callErr := prov.Contains(ctx, canceled)
		require.ErrorIs(t, callErr, valkeysegment.ErrCanceled)

		require.NoError(t, prov.Shutdown(context.Background()))
	})
}

func TestProvider_Contains_ReconnectRetriesImmediatelyAfterJoinedDialExpires(t *testing.T) {
	t.Parallel()

	const (
		bound           = 10 * time.Millisecond
		handshake       = 25 * time.Millisecond
		callerATimeout  = 15 * time.Millisecond
		earlyCheckDelay = 40 * time.Millisecond
		gapWaitDelay    = 300 * time.Millisecond
		maxFastRecovery = 200 * time.Millisecond
	)

	tests := []struct {
		name              string
		refuseFirst       int64
		wantEarlySuccess  uint64
		wantRecoveredFast bool
	}{
		{
			name:              "joined expired dial retries immediately without sleeping reviveGap",
			refuseFirst:       0,
			wantEarlySuccess:  1,
			wantRecoveredFast: true,
		},
		{
			name:              "refused dial still waits reviveGap before retrying",
			refuseFirst:       1000,
			wantEarlySuccess:  0,
			wantRecoveredFast: false,
		},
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

				// Warm up shards 0 & 1, break shard 0, reset streak on healthy shard 1, then record streak = 1.
				require.NoError(t, prov.Contains(t.Context(),
					[]segment.Lookup{lk(rig.names[0], idAlice), lk(rig.names[1], idAlice)}))
				rig.stubs[0].Fail()
				//nolint:errcheck // test severs shard 0 connection
				_ = prov.Contains(t.Context(), []segment.Lookup{lk(rig.names[0], idAlice)})
				rig.stubs[0].Heal()
				rig.slow.Store(true)
				require.NoError(t, prov.Contains(t.Context(), []segment.Lookup{lk(rig.names[1], idAlice)}))
				//nolint:errcheck // lookup 1 uses bound timeout (ClassTimeout) to reach streak = 1
				_ = prov.Contains(t.Context(), []segment.Lookup{lk(rig.names[0], idAlice)})

				synctest.Wait()

				if tt.refuseFirst > 0 {
					runRefusedDialCase(t, rig, prov, tt.refuseFirst, tt.wantEarlySuccess, earlyCheckDelay, gapWaitDelay)

					return
				}

				runJoinedDialCase(
					t, rig, prov, callerATimeout, earlyCheckDelay, maxFastRecovery, tt.wantEarlySuccess,
				)
			})
		})
	}
}

func runRefusedDialCase(
	t *testing.T,
	rig *shardRig,
	prov *valkeysegment.Provider,
	refuseFirst int64,
	wantEarlySuccess uint64,
	earlyCheckDelay, gapWaitDelay time.Duration,
) {
	t.Helper()

	rig.refuse.Store(refuseFirst)
	//nolint:errcheck // triggers ClassUnavailable (streak = 2) and refuses reconnect attempt 1
	_ = prov.Contains(t.Context(), []segment.Lookup{lk(rig.names[0], idAlice)})

	synctest.Wait()
	// Attempt 1 is now parked in reviveGap; clear refuse so an immediate retry would succeed within earlyCheckDelay.
	rig.refuse.Store(0)

	assert.Equal(t, uint64(1), prov.Reconnects().Started)

	time.Sleep(earlyCheckDelay)
	synctest.Wait()
	assert.Equal(t, wantEarlySuccess, prov.Reconnects().Succeeded)

	time.Sleep(gapWaitDelay)
	synctest.Wait()
	assert.Equal(t, uint64(1), prov.Reconnects().Succeeded)

	check := []segment.Lookup{lk(rig.names[0], idAlice)}
	require.NoError(t, prov.Contains(t.Context(), check))
	assert.Equal(t, segment.Member, check[0].State)
	require.NoError(t, prov.Shutdown(context.Background()))
}

func runJoinedDialCase(
	t *testing.T,
	rig *shardRig,
	prov *valkeysegment.Provider,
	callerATimeout, earlyCheckDelay, maxFastRecovery time.Duration,
	wantEarlySuccess uint64,
) {
	t.Helper()

	callerADone := make(chan struct{})

	go func() {
		defer close(callerADone)

		ctxA, cancelA := context.WithTimeout(t.Context(), callerATimeout)
		defer cancelA()

		cmd := rig.client.B().Exists().Key("seg:{" + rig.names[0] + "}").Build()
		//nolint:errcheck // caller A is expected to time out mid-handshake
		_ = rig.client.Do(ctxA, cmd).Error()
	}()

	synctest.Wait()

	started := time.Now()
	mixed := []segment.Lookup{lk(rig.names[1], idAlice), lk(rig.names[0], idAlice)}
	//nolint:errcheck // joins caller A's dial and hits bound timeout (streak = 2), starting reconnectLoop
	_ = prov.Contains(t.Context(), mixed)

	assert.Equal(t, segment.Member, mixed[0].State)
	<-callerADone
	synctest.Wait()

	time.Sleep(earlyCheckDelay)
	synctest.Wait()

	assert.Equal(t, uint64(1), prov.Reconnects().Started)
	assert.Equal(t, wantEarlySuccess, prov.Reconnects().Succeeded)
	assert.Less(t, time.Since(started), maxFastRecovery)

	check := []segment.Lookup{lk(rig.names[0], idAlice)}
	require.NoError(t, prov.Contains(t.Context(), check))
	assert.Equal(t, segment.Member, check[0].State)
	require.NoError(t, prov.Shutdown(context.Background()))
}
