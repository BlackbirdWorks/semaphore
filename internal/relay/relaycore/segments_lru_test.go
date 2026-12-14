package relaycore_test

import (
	"context"
	"iter"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// memoryKind is a kind of segment store (the type redis) that serves every lookup from one in-memory source.
type memoryKind struct{ source *segmenttest.MemorySource }

type (
	lookupCaps   struct{ segment.NoCapabilities }
	snapshotCaps struct{}
)

func (lookupCaps) Contains(context.Context, []segment.Lookup) error { return nil }

func (snapshotCaps) Version(context.Context, string) (string, error) { return "", nil }

func (snapshotCaps) Members(context.Context, string) iter.Seq2[string, error] {
	return func(func(string, error) bool) {}
}

func (memoryKind) Type() string { return bootstrap.TypeRedis }

func (memoryKind) Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{Provider: lookupCaps{}, Source: snapshotCaps{}, Versioner: snapshotCaps{}}
}

func (k memoryKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{Dial: func(context.Context) (segmentstore.Handle, error) { return memoryHandle(k), nil }}
}

type memoryHandle struct{ source *segmenttest.MemorySource }

func (h memoryHandle) Bind(segment.MissingKey, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: h.source, Versioner: h.source, Source: h.source}, nil
}

func (memoryHandle) Close() error { return nil }

// The settings of segments.lru in the bootstrap file reach the cache of the lookup segments of the relay, and the keys
// that a segment writes win over them, key by key.
func TestSegments_LRUFromTheBootstrap(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		source := segmenttest.NewMemorySource(map[string][]string{"beta": {"user"}})
		opts := secretOptions(nil)

		dir := t.TempDir()
		put := filePut(t, dir)
		put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
			"  - {name: beta, connection: store, mode: lookup, lru: {negativeTtl: 9s}, version: {value: v1}}\n"))
		put("flags/a.yaml", []byte(flagName+":\n  variations: {on: 1, off: 0}\n  targeting:\n"+
			"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"))
		put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
			"segments:\n  - {key: segments/s.yaml}\n"))

		deps, harness := newBubbleDeps(t, opts)
		deps.SegmentKinds = []segmentstore.Kind{memoryKind{source: source}}

		doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
			"  store: {type: redis, addresses: [\"127.0.0.1:1\"]}\n" +
			quietTail("    - {connection: "+connName+", prefix: flagsets/}\n", "") +
			"segments:\n  lru: {ttl: 7m, negativeTtl: 3s, maxEntries: 123, shards: 3}\n"

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		got := harness.core.Status().Segments.Sets["one"].Lookups["beta"]
		assert.Equal(t, relaycore.SegmentLookupState{
			Breaker: "closed", MaxEntries: 123, Shards: 3, VersionHash: "3bfc269594ef6492",
		}, got,
			"segments.lru gives the entries and shards, and /info shows a hash of the version, not the value")

		// the ttls are not part of the status: the cache answers with them, so they are read from the view
		set, _ := harness.core.Holder().Load().Route("key-one")
		require.NotNil(t, set)
		require.NotNil(t, set.Segments)
		require.NotNil(t, set.Segments.View)

		view := set.Segments.View.LookupStatus()["beta"]
		assert.Equal(t, 7*time.Minute, view.TTL, "segments.lru gives the ttl")
		assert.Equal(t, 9*time.Second, view.NegativeTTL, "the segment gives the negative ttl")
	})
}
