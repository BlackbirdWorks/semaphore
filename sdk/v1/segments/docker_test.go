//go:build docker

package segments_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	nameGrace    = "grace"
	relayTTL     = time.Minute
	relayTimeout = 10 * time.Second
	versionOf    = "semaphore:segment:vip:version"
)

var errDied = errors.New("the process died")

// box holds a client, so that a helper returns a type and not an interface.
type box struct{ valkey.Client }

// manualClock is the clock of the resolver of a test: it moves when the test says so.
type manualClock struct{ nanos atomic.Int64 }

// env is a real Valkey with a writer and the view of a relay of the same segments.
type env struct {
	clock   *manualClock
	backend *valkeystore.Store
	writer  *segments.Writer
	prov    *valkeysegment.Provider
	relay   *resolver.Resolver
}

// dyingStore applies what a writer sends, and then neither announces nor records: the process of the writer died.
type dyingStore struct{ store.Store }

// valkeyOf starts a real Valkey and returns a client of it that the test closes.
func valkeyOf(t *testing.T) *box {
	t.Helper()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	require.Eventually(t, func() bool { return client.Do(instantCtx(t), client.B().Ping().Build()).Error() == nil },
		30*time.Second, 100*time.Millisecond, "the server does not answer")

	return &box{Client: client}
}

func startNode(tb testing.TB) *segmenttest.Server {
	tb.Helper()

	return segmenttest.StartServer(tb, segmenttest.ValkeyImage)
}

func TestDocker_contract(t *testing.T) {
	t.Parallel()

	for name, start := range map[string]func(testing.TB) *segmenttest.Server{
		"a Valkey node":    startNode,
		"a Valkey cluster": segmenttest.StartCluster,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			runContract(t, start)
		})
	}
}

// TestDocker_writerSuites runs the suites of the writer (a call that changes nothing, a damaged metadata record)
// against a real Valkey node. A cluster is not covered: the keys that the suites touch are not placed for one.
func TestDocker_writerSuites(t *testing.T) {
	t.Parallel()

	client := valkeyOf(t)

	segmenttest.RunNoChange(t, func(t *testing.T) store.Store {
		t.Helper()

		backend, err := valkeystore.New(client)
		require.NoError(t, err)

		return backend
	})

	segmenttest.RunDamagedMeta(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
		t.Helper()

		backend, err := valkeystore.New(client)
		require.NoError(t, err)

		return backend, segmenttest.NewValkeyRaw(client)
	})

	// the lock always expires, on the clock of a real server (one row waits about a second)
	segmenttest.RunLockExpiry(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
		t.Helper()

		backend, err := valkeystore.New(client)
		require.NoError(t, err)

		return backend, segmenttest.NewValkeyRaw(client)
	}, true)

	// a lock key without an expiry gets one from the next call of its holder
	segmenttest.RunLockHealed(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
		t.Helper()

		backend, err := valkeystore.New(client)
		require.NoError(t, err)

		return backend, segmenttest.NewValkeyRaw(client)
	})
}

func runContract(t *testing.T, start func(testing.TB) *segmenttest.Server) {
	t.Helper()

	srv := start(t)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	segmentstest.RunContract(t, func(t *testing.T) (store.Store, segmentstest.ExpireFunc) {
		t.Helper()

		backend, newErr := valkeystore.New(client)
		require.NoError(t, newErr)

		return backend, func(ctx context.Context, t *testing.T, ref *store.Ref) {
			t.Helper()

			keys, keysErr := segmentadmin.ImportKeys(ref.Key, "")
			require.NoError(t, keysErr)
			require.NoError(t, client.Do(ctx, client.B().Del().Key(keys.Lock).Build()).Error())
		}
	})
}

func (c *manualClock) now() time.Time { return time.Unix(0, c.nanos.Load()) }

func (c *manualClock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

// relayOf is what a relay does with the segments: the provider over the same Valkey, and a resolver with a cache that
// lives relayTTL on a clock of the test.
func relayOf(t *testing.T, client *box, clk *manualClock) (*valkeysegment.Provider, *resolver.Resolver) {
	t.Helper()

	prov, err := valkeysegment.New(client, &valkeysegment.Options{
		Timeout: relayTimeout,
		Segments: map[string]valkeysegment.SegmentOptions{
			segVIP:  {Key: vipKey, VersionKey: versionOf, Snapshot: true},
			segCats: {Key: catsKey, Layout: valkeysegment.LayoutKeys},
		},
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		MissingKey:       "",
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
	require.NoError(t, err)
	require.NoError(t, prov.Init(instantCtx(t)))

	res, err := resolver.New(prov, &resolver.Options{
		Now: clk.now,
		Default: resolver.SegmentOptions{
			Normalize: resolver.NormalizeTrimLower, TTL: relayTTL, NegativeTTL: relayTTL, NoBreaker: true,
		},
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), relayTimeout)
		defer cancel()

		require.NoError(t, res.Shutdown(ctx))
	})

	return prov, res
}

func stateOf(t *testing.T, res *resolver.Resolver, id string) segment.State {
	t.Helper()

	lookups := []segment.Lookup{{Segment: segCats, ID: id}}
	require.NoError(t, res.Contains(instantCtx(t), lookups))

	return lookups[0].State
}

func newEnv(t *testing.T) *env {
	t.Helper()

	client := valkeyOf(t)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, definitions(), segments.WithNormalize(segments.NormalizeTrimLower))
	require.NoError(t, err)

	clk := &manualClock{}
	clk.nanos.Store(time.Now().UnixNano()) // only a starting point: the clock then moves by the test alone
	prov, relay := relayOf(t, client, clk)

	return &env{clock: clk, backend: backend, writer: writer, prov: prov, relay: relay}
}

func TestDocker_lookupChangeIsSeenAfterTheCacheTime(t *testing.T) {
	t.Parallel()

	env := newEnv(t)

	rep, err := env.writer.Set(instantCtx(t), segCats, []string{"Ada", nameGrace})
	require.NoError(t, err)
	assert.Equal(t, int64(2), rep.Added)
	assert.Empty(t, rep.Announced)

	assert.Equal(t, segment.Member, stateOf(t, env.relay, " ADA "))
	assert.Equal(t, segment.NotMember, stateOf(t, env.relay, "linus"))

	_, err = env.writer.Set(instantCtx(t), segCats, []string{nameGrace, "linus"})
	require.NoError(t, err)

	// in place, nothing announced: the relay answers from its cache until the entry expires
	assert.Equal(t, segment.Member, stateOf(t, env.relay, "ada"))
	assert.Equal(t, segment.NotMember, stateOf(t, env.relay, "linus"))

	env.clock.advance(relayTTL + time.Second)

	assert.Equal(t, segment.NotMember, stateOf(t, env.relay, "ada"))
	assert.Equal(t, segment.Member, stateOf(t, env.relay, "linus"))
}

func TestDocker_snapshotChangeIsAnnouncedOnce(t *testing.T) {
	t.Parallel()

	env := newEnv(t)

	before, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)

	rep, err := env.writer.Set(instantCtx(t), segVIP, []string{"a", "b", "c"})
	require.NoError(t, err)
	assert.Equal(t, int64(3), rep.Added)
	assert.NotEmpty(t, rep.Announced)

	after, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.Contains(t, after, rep.Announced)
	assert.NotEqual(t, before, after)
	assert.ElementsMatch(t, []string{"a", "b", "c"}, pulled(t, env.prov, segVIP))

	same, err := env.writer.Set(instantCtx(t), segVIP, []string{"c", "b", "a"})
	require.NoError(t, err)
	assert.Zero(t, same.Writes)

	unchanged, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.Equal(t, after, unchanged, "the same list announces nothing")

	_, err = env.writer.Set(instantCtx(t), segVIP, []string{"c", "d", "e", "f"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"c", "d", "e", "f"}, pulled(t, env.prov, segVIP))
}

func TestDocker_readsMatchWhatTheRelayReads(t *testing.T) {
	t.Parallel()

	env := newEnv(t)

	_, err := env.writer.Set(instantCtx(t), segCats, []string{nameGrace, "linus"})
	require.NoError(t, err)

	_, err = env.writer.Set(instantCtx(t), segVIP, []string{"c", "d", "e", "f"})
	require.NoError(t, err)

	got, err := env.writer.Contains(instantCtx(t), segCats, " GRACE ", "ada", "linus")
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false, true}, got)

	var members []string

	for id, memberErr := range env.writer.Members(instantCtx(t), segVIP) {
		require.NoError(t, memberErr)

		members = append(members, id)
	}

	assert.ElementsMatch(t, []string{"c", "d", "e", "f"}, members)

	stat, err := env.writer.Stat(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.Equal(t, int64(4), stat.Count)
	require.True(t, stat.HasMeta)
	assert.Equal(
		t,
		[3]any{layoutSet, modeSnapshot, int64(4)},
		[3]any{string(stat.Meta.Layout), string(stat.Meta.Mode), stat.Meta.Members},
	)
}

func TestDocker_secondWriterIsRefused(t *testing.T) {
	t.Parallel()

	env := newEnv(t)
	ref := refOf(segVIP)

	held, err := env.backend.Lock(instantCtx(t), ref, "someone", time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, err = env.writer.Set(instantCtx(t), segVIP, []string{"z"})
	require.ErrorIs(t, err, segments.ErrWriterRunning)
	require.NoError(t, env.backend.Unlock(instantCtx(t), ref, "someone"))
}

func pulled(t *testing.T, prov *valkeysegment.Provider, name string) []string {
	t.Helper()

	var out []string

	for id, err := range prov.Members(instantCtx(t), name) {
		require.NoError(t, err)

		out = append(out, id)
	}

	return out
}

func TestDocker_largeChangeSwaps(t *testing.T) {
	t.Parallel()

	client := valkeyOf(t)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, definitions())
	require.NoError(t, err)

	first := make([]string, 0, 3000)
	for i := range 3000 {
		first = append(first, "m-"+string(rune('a'+i%26))+"-"+time.Duration(i).String())
	}

	rep, err := writer.Set(instantCtx(t), segVIP, first)
	require.NoError(t, err)
	assert.True(t, rep.Swapped, "the first load of a snapshot set is a swap")

	second := append([]string{"new-1", "new-2"}, first[:1000]...)

	rep, err = writer.Set(instantCtx(t), segVIP, second)
	require.NoError(t, err)
	assert.True(t, rep.Swapped)
	assert.Equal(t, int64(2), rep.Added)
	assert.Equal(t, int64(2000), rep.Removed)

	stat, err := writer.Stat(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.Equal(t, int64(1002), stat.Count)
	assert.Equal(t, int64(2), stat.Meta.Version)
}

func (dyingStore) Announce(context.Context, *store.Lease, string, string) error { return errDied }

func (dyingStore) WriteMeta(context.Context, *store.Lease, string, *store.MetaWrite) (int64, error) {
	return 0, errDied
}

// TestDocker_Set_diesBeforeSignal runs the sequence of a writer that dies after its writes against real Valkey: the
// pending mark is in the store, so the same list from a new writer announces exactly once.
func TestDocker_Set_diesBeforeSignal(t *testing.T) {
	t.Parallel()

	client := valkeyOf(t)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	defs := []segments.Definition{{Name: segVIP, Mode: segments.ModeSnapshot, VersionKey: versionOf}}
	writerOf := func(back store.Store) *segments.Writer {
		writer, newErr := segments.New(back, defs, segments.WithSwapShare(0))
		require.NoError(t, newErr)

		return writer
	}

	ctx := instantCtx(t)

	rep, err := writerOf(backend).Set(ctx, segVIP, []string{"a", "b"})
	require.NoError(t, err)
	require.Equal(t, int64(1), rep.MetaWritten)

	_, err = writerOf(dyingStore{Store: backend}).Set(ctx, segVIP, []string{"a", "c"})
	require.ErrorIs(t, err, errDied)

	meta, _, err := backend.Meta(ctx, vipMeta)
	require.NoError(t, err)
	assert.NotEmpty(t, meta.Pending)

	before, _, err := backend.Value(ctx, versionOf)
	require.NoError(t, err)

	next := writerOf(backend)

	rep, err = next.Set(ctx, segVIP, []string{"c", "a"})
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Announced)
	assert.Equal(t, int64(2), rep.MetaWritten)

	after, _, err := backend.Value(ctx, versionOf)
	require.NoError(t, err)
	assert.NotEqual(t, before, after)

	meta, _, err = backend.Meta(ctx, vipMeta)
	require.NoError(t, err)
	assert.Empty(t, meta.Pending)

	again, err := next.Set(ctx, segVIP, []string{"a", "c"})
	require.NoError(t, err)
	assert.Equal(t, [2]any{"", int64(0)}, [2]any{again.Announced, again.MetaWritten})
}

// TestDocker_recordSendsTheSignalOfSet: on a real Valkey, Record of a snapshot segment with a version key writes it
// once and counts the metadata up once; a second Record of the same mark writes nothing; with WithKeyWritten the key
// stays as the change left it.
func TestDocker_recordSendsTheSignalOfSet(t *testing.T) {
	t.Parallel()

	env := newEnv(t)

	_, err := env.writer.Set(instantCtx(t), segVIP, []string{"a", "b"})
	require.NoError(t, err)

	before, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)

	mark, err := markUnderLock(t, env.backend, env.writer, segVIP)
	require.NoError(t, err)

	rep, err := segmentpending.Record(instantCtx(t), env.writer, segVIP, mark)
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Announced)
	assert.Equal(t, int64(2), rep.MetaWritten)

	after, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.NotEqual(t, before, after, "the record announced the change")

	again, err := segmentpending.Record(instantCtx(t), env.writer, segVIP, mark)
	require.NoError(t, err)
	assert.Zero(t, again.MetaWritten)

	unchanged, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.Equal(t, after, unchanged, "a second record of the mark writes nothing")

	next, err := markUnderLock(t, env.backend, env.writer, segVIP)
	require.NoError(t, err)

	kept, err := segmentpending.Record(instantCtx(t), env.writer, segVIP, next, segmentpending.WithKeyWritten())
	require.NoError(t, err)
	assert.Empty(t, kept.Announced)

	final, err := env.prov.Version(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.Equal(t, after, final, "the key written by the change itself is not written again")
}
