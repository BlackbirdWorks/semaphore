//go:build docker

package segments_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	relayTTL     = time.Minute
	relayTimeout = 10 * time.Second
	versionOf    = "semaphore:segment:vip:version"
)

// valkeyOf starts a real Valkey and returns a client of it that the test closes.
func valkeyOf(t *testing.T) (valkey.Client, *segmenttest.Server) {
	t.Helper()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	require.Eventually(t, func() bool { return client.Do(t.Context(), client.B().Ping().Build()).Error() == nil },
		30*time.Second, 100*time.Millisecond, "the server does not answer")

	return client, srv
}

func TestDocker_contract(t *testing.T) {
	t.Parallel()

	for name, start := range map[string]func(testing.TB) *segmenttest.Server{
		"a Valkey node": func(tb testing.TB) *segmenttest.Server { return segmenttest.StartServer(tb, segmenttest.ValkeyImage) },
		"a Valkey cluster": segmenttest.StartCluster,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			runContract(t, start)
		})
	}
}

func runContract(t *testing.T, start func(testing.TB) *segmenttest.Server) {
	t.Helper()

	srv := start(t)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	segmentstest.RunContract(t, func(t *testing.T) store.Store {
		t.Helper()

		st, err := valkeystore.New(client)
		require.NoError(t, err)

		return st
	})
}

// manualClock is the clock of the resolver of a test: it moves when the test says so.
type manualClock struct{ nanos atomic.Int64 }

func (c *manualClock) now() time.Time { return time.Unix(0, c.nanos.Load()) }

func (c *manualClock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

// relayOf is what a relay does with the segments: the provider over the same Valkey, and a resolver with a cache that
// lives relayTTL on a clock of the test.
func relayOf(t *testing.T, client valkey.Client, clk *manualClock) (*valkeysegment.Provider, *resolver.Resolver) {
	t.Helper()

	prov, err := valkeysegment.New(client, &valkeysegment.Options{
		Timeout: relayTimeout,
		Segments: map[string]valkeysegment.SegmentOptions{
			"vip":  {Key: vipKey, VersionKey: versionOf, Snapshot: true},
			"cats": {Key: catsKey, Layout: valkeysegment.LayoutKeys},
		},
	})
	require.NoError(t, err)
	require.NoError(t, prov.Init(t.Context()))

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

		_ = res.Shutdown(ctx)
	})

	return prov, res
}

func stateOf(t *testing.T, res *resolver.Resolver, name, id string) segment.State {
	t.Helper()

	lookups := []segment.Lookup{{Segment: name, ID: id}}
	require.NoError(t, res.Contains(t.Context(), lookups))

	return lookups[0].State
}

func TestDocker_writerAndRelay(t *testing.T) {
	t.Parallel()

	client, _ := valkeyOf(t)

	st, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(st, definitions(), segments.WithNormalize(resolver.NormalizeTrimLower))
	require.NoError(t, err)

	clk := &manualClock{}
	clk.nanos.Store(time.Now().UnixNano()) // only a starting point: the clock then moves by the test alone
	prov, res := relayOf(t, client, clk)

	t.Run("a lookup change is seen by a relay after its cache time", func(t *testing.T) {
		rep, err := writer.Set(t.Context(), "cats", []string{"Ada", "grace"})
		require.NoError(t, err)
		assert.Equal(t, int64(2), rep.Added)
		assert.Empty(t, rep.Version)

		assert.Equal(t, segment.Member, stateOf(t, res, "cats", " ADA "))
		assert.Equal(t, segment.NotMember, stateOf(t, res, "cats", "linus"))

		_, err = writer.Set(t.Context(), "cats", []string{"grace", "linus"})
		require.NoError(t, err)

		// in place, nothing announced: the relay answers from its cache until the entry expires
		assert.Equal(t, segment.Member, stateOf(t, res, "cats", "ada"))
		assert.Equal(t, segment.NotMember, stateOf(t, res, "cats", "linus"))

		clk.advance(relayTTL + time.Second)

		assert.Equal(t, segment.NotMember, stateOf(t, res, "cats", "ada"))
		assert.Equal(t, segment.Member, stateOf(t, res, "cats", "linus"))
	})

	t.Run("a snapshot change is announced once and every relay pulls it", func(t *testing.T) {
		before, err := prov.Version(t.Context(), "vip")
		require.NoError(t, err)

		rep, err := writer.Set(t.Context(), "vip", []string{"a", "b", "c"})
		require.NoError(t, err)
		assert.Equal(t, int64(3), rep.Added)
		assert.NotEmpty(t, rep.Version)

		after, err := prov.Version(t.Context(), "vip")
		require.NoError(t, err)
		assert.Contains(t, after, rep.Version)
		assert.NotEqual(t, before, after)
		assert.ElementsMatch(t, []string{"a", "b", "c"}, pulled(t, prov, "vip"))

		same, err := writer.Set(t.Context(), "vip", []string{"c", "b", "a"})
		require.NoError(t, err)
		assert.Zero(t, same.Writes)

		unchanged, err := prov.Version(t.Context(), "vip")
		require.NoError(t, err)
		assert.Equal(t, after, unchanged, "the same list announces nothing")

		_, err = writer.Set(t.Context(), "vip", []string{"c", "d", "e", "f"})
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"c", "d", "e", "f"}, pulled(t, prov, "vip"))
	})

	t.Run("the reads match what the relay reads", func(t *testing.T) {
		got, err := writer.Contains(t.Context(), "cats", " GRACE ", "ada", "linus")
		require.NoError(t, err)
		assert.Equal(t, []bool{true, false, true}, got)

		var members []string

		for id, memberErr := range writer.Members(t.Context(), "vip") {
			require.NoError(t, memberErr)

			members = append(members, id)
		}

		assert.ElementsMatch(t, []string{"c", "d", "e", "f"}, members)

		stat, err := writer.Stat(t.Context(), "vip")
		require.NoError(t, err)
		assert.Equal(t, int64(4), stat.Count)
		require.NotNil(t, stat.Meta)
		assert.Equal(t, [3]any{"set", "snapshot", int64(4)}, [3]any{stat.Meta.Layout, stat.Meta.Mode, stat.Meta.Members})
	})

	t.Run("a second writer is refused while the first one runs", func(t *testing.T) {
		ref := refOf("vip")

		held, err := st.Lock(t.Context(), ref, "someone", time.Minute)
		require.NoError(t, err)
		require.True(t, held)

		_, err = writer.Set(t.Context(), "vip", []string{"z"})
		require.ErrorIs(t, err, segments.ErrWriterRunning)
		require.NoError(t, st.Unlock(t.Context(), ref, "someone"))
	})
}

func pulled(t *testing.T, prov *valkeysegment.Provider, name string) []string {
	t.Helper()

	var out []string

	for id, err := range prov.Members(t.Context(), name) {
		require.NoError(t, err)

		out = append(out, id)
	}

	return out
}

func TestDocker_largeChangeSwaps(t *testing.T) {
	t.Parallel()

	client, _ := valkeyOf(t)

	st, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(st, definitions())
	require.NoError(t, err)

	first := make([]string, 0, 3000)
	for i := range 3000 {
		first = append(first, "m-"+string(rune('a'+i%26))+"-"+time.Duration(i).String())
	}

	rep, err := writer.Set(t.Context(), "vip", first)
	require.NoError(t, err)
	assert.True(t, rep.Swapped, "the first load of a snapshot set is a swap")

	second := append([]string{"new-1", "new-2"}, first[:1000]...)

	rep, err = writer.Set(t.Context(), "vip", second)
	require.NoError(t, err)
	assert.True(t, rep.Swapped)
	assert.Equal(t, int64(2), rep.Added)
	assert.Equal(t, int64(2000), rep.Removed)

	stat, err := writer.Stat(t.Context(), "vip")
	require.NoError(t, err)
	assert.Equal(t, int64(1002), stat.Count)
	assert.Equal(t, int64(2), stat.Meta.Version)
}
