package relaycore_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// sizedKind is a kind of segment store whose store can count a set, so its small sets are held whole.
type sizedKind struct{ source *segmenttest.MemorySource }

func (sizedKind) Type() string { return bootstrap.TypeRedis }

func (sizedKind) Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider: lookupCaps{}, Source: snapshotCaps{}, Versioner: snapshotCaps{}, Sizer: sizerCaps{},
	}
}

func (k sizedKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{Dial: func(context.Context) (segmentstore.Handle, error) { return sizedHandle(k), nil }}
}

type sizerCaps struct{}

func (sizerCaps) Size(context.Context, string) (int, error) { return 0, nil }

type sizedHandle struct{ source *segmenttest.MemorySource }

func (h sizedHandle) Bind(segment.MissingKey, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: h.source, Versioner: h.source, Source: h.source, Sizer: h.source}, nil
}

func (sizedHandle) Close() error { return nil }

// A small lookup set is held whole through the real relay: the poll of the loop reads it, the status says so (the
// members and the time of the read, in UTC), and the evaluations of the flag then reach the store for no lookup.
func TestSegments_AHeldSetAnswersTheEvaluations(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{"beta": {"user", "other"}})
	opts := secretOptions(map[string]string{hookEnv: deadURL})

	dir := t.TempDir()
	put := filePut(t, dir)
	put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
		"  - {name: beta, connection: store, mode: lookup}\n"))
	put("flags/a.yaml", []byte(flagName+":\n  variations: {on: 1, off: 0}\n  targeting:\n"+
		"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"))
	put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
		"segments:\n  - {key: segments/s.yaml}\n"))

	deps, harness := newDeps(t, opts)
	deps.SegmentKinds = []segmentstore.Kind{sizedKind{source: source}}

	gate := segmentGate{ticks: make(chan struct{})}
	deps.SegmentWait = gate.wait

	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
		"  store: {type: redis, addresses: [\"127.0.0.1:1\"]}\n" + controlDoc(connName, "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	go func() { // the evaluations are events for the exporter of the harness, which holds 256: drain them
		for {
			select {
			case <-harness.exports.got:
			case <-t.Context().Done():
				return
			}
		}
	}()

	// a request builds the binding of the connection; the loop then reads the set
	got, _ := harness.value("key-one")
	assert.Equal(t, 1, got, "the user is a member")

	state := func() (bool, int, time.Time) {
		beta := harness.core.Status().Segments.Sets["one"].Lookups["beta"]

		return beta.Held, beta.HeldMembers, beta.HeldAt
	}

	gate.tickUntil(t, "the set is held", func() bool {
		held, _, _ := state()

		return held
	})

	held, members, at := state()
	assert.True(t, held)
	assert.Equal(t, 2, members)
	assert.False(t, at.IsZero())
	assert.Equal(t, time.UTC, at.Location())

	before := source.Calls(segmenttest.OpContains)

	got, _ = harness.value("key-one")
	assert.Equal(t, 1, got)
	require.Equal(t, before, source.Calls(segmenttest.OpContains), "answered from the held set")
}
