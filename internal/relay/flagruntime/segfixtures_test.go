package flagruntime_test

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const connAudiences = "audiences"

const lookupDoc = segHeader + "  - name: audience\n    connection: audiences\n    mode: lookup\n"

const audienceFlag = "audience-flag"

const kindRedis = "redis"

const viewFlagsYAML = `
audience-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
twin-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
typed-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'user.id in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
either-flag:
  variations: {on: true, off: false}
  targeting:
    - name: audience
      query: 'targetingKey in segment("audience") or
        targetingKey in segment("strict")'
      variation: on
  defaultRule: {name: default, variation: off}
tenant-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: tenant, query: 'tenant in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
tenant-twin:
  variations: {on: true, off: false}
  targeting:
    - {name: tenant, query: 'tenant in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
ghost-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: ghost, query: 'targetingKey in segment("ghost")', variation: on}
  defaultRule: {name: default, variation: off}
plain-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
`

const rejectedNoticePrefix = "the dynamic definitions that the connections cannot serve are rejected, " +
	"the others are applied: "

const tenantAttribute = "tenant"

var errStoreDown = errors.New("the store is down")

var errNoConnection = errors.New("no such connection")

// memBinder binds every definition of the connection "audiences" to one in-memory source.
type memBinder struct {
	source  *segmenttest.MemorySource
	missing []segment.MissingKey
	mu      sync.Mutex
	binds   atomic.Int32
	failed  bool
}

type (
	lookupProvider   struct{ segment.NoCapabilities }
	snapshotProvider struct{}
)

// countingHandler counts the records it gets.
type countingHandler struct{ records *atomic.Int64 }

func audienceDoc(connection, mode string) string {
	def := "  - name: audience\n    connection: " + connection + "\n"
	if mode != "" {
		def += "    mode: " + mode + "\n"
	}

	return segHeader + "  - name: beta\n    members: [alice]\n" + def
}

func (b *memBinder) Bind(
	connection string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	b.binds.Add(1)

	b.mu.Lock()

	for i := range defs {
		b.missing = append(b.missing, defs[i].Missing)
	}

	b.mu.Unlock()

	if b.failed || connection != connAudiences {
		return nil, errNoConnection
	}

	return &segmentruntime.Binding{Provider: b.source, Versioner: b.source, Source: b.source}, nil
}

func viewBuilder(tb testing.TB, binder segmentruntime.Binder) *flagruntime.Builder {
	tb.Helper()

	return viewBuilderWith(tb, &segmentruntime.Env{Binder: binder})
}

func viewBuilderWith(tb testing.TB, env *segmentruntime.Env) *flagruntime.Builder {
	tb.Helper()

	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}

	return flagruntime.NewBuilder(newService(tb), flagruntime.BuilderOptions{SegmentStores: stores, Segments: env})
}

func viewContent(tb testing.TB, doc string) *flagruntime.Content {
	tb.Helper()

	return content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
		segObject: segObj(doc),
		setsName: setsObj(tb, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})
}

func bothStore() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  lookupProvider{},
		Source:    snapshotProvider{},
		Versioner: snapshotProvider{},
	}
}

func (lookupProvider) Contains(context.Context, []segment.Lookup) error { return nil }

func (snapshotProvider) Version(context.Context, string) (string, error) { return "", nil }

func (snapshotProvider) Members(context.Context, string) iter.Seq2[string, error] {
	return func(func(string, error) bool) {}
}

// lookupStore serves the lookup mode only, snapshotStore the snapshot mode only, bothStore both.
func lookupStore() segment.StoreCapabilities {
	return segment.StoreCapabilities{Provider: lookupProvider{}}
}

func snapshotStore() segment.StoreCapabilities {
	return segment.StoreCapabilities{Source: snapshotProvider{}, Versioner: snapshotProvider{}}
}

func viewSet(t *testing.T, binder segmentruntime.Binder, doc string) *flagruntime.FlagSet {
	t.Helper()

	return buildAndCommit(t, viewBuilder(t, binder), viewContent(t, doc)).Runtime.FlagSets["a"]
}

func (countingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h countingHandler) Handle(context.Context, slog.Record) error {
	h.records.Add(1)

	return nil
}

func (h countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h countingHandler) WithGroup(string) slog.Handler { return h }
