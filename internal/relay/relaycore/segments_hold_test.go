package relaycore_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// sizedKind is a kind of segment store whose store can count a set, so its small sets are held whole.
type sizedKind struct{ source *segmenttest.MemorySource }

type sizerCaps struct{}

type sizedHandle struct{ source *segmenttest.MemorySource }

func (sizedKind) Type() string { return bootstrap.TypeRedis }

func (sizedKind) Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider: lookupCaps{}, Source: snapshotCaps{}, Versioner: snapshotCaps{}, Sizer: sizerCaps{},
	}
}

func (k sizedKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{Dial: func(context.Context) (segmentstore.Handle, error) { return sizedHandle(k), nil }}
}

func (sizerCaps) Size(context.Context, string) (int, error) { return 0, nil }

func (h sizedHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: h.source, Versioner: h.source, Source: h.source, Sizer: h.source}, nil
}

func (sizedHandle) Close() error { return nil }

// A small lookup set is held whole through the real relay: the poll of the loop reads it, the status says so (the
// members and the time of the read, in UTC), and the evaluations of the flag then reach the store for no lookup.
func TestSegments_AHeldSetAnswersTheEvaluations(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		type heldOutcome struct {
			loc     *time.Location
			members int
			held    bool
			hasAt   bool
		}

		source := segmenttest.NewMemorySource(map[string][]string{"beta": {"user", "other"}})
		opts := secretOptions(nil)

		dir := t.TempDir()
		put := filePut(t, dir)
		put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
			"  - {name: beta, connection: store, mode: lookup}\n"))
		put("flags/a.yaml", []byte(flagName+":\n  variations: {on: 1, off: 0}\n  targeting:\n"+
			"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"))
		put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
			"segments:\n  - {key: segments/s.yaml}\n"))

		deps, harness := newBubbleDeps(t, opts)
		deps.SegmentKinds = []segmentstore.Kind{sizedKind{source: source}}

		gate := segmentGate{ticks: make(chan struct{})}
		deps.SegmentWait = gate.wait

		doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
			"  store: {type: redis, addresses: [\"127.0.0.1:1\"]}\n" +
			quietTail("    - {connection: "+connName+", prefix: flagsets/}\n", "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		// a request builds the binding of the connection; the loop then reads the set
		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)

		state := func() heldOutcome {
			beta := harness.core.Status().Segments.Sets["one"].Lookups["beta"]

			return heldOutcome{
				held:    beta.Held,
				members: beta.HeldMembers,
				hasAt:   !beta.HeldAt.IsZero(),
				loc:     beta.HeldAt.Location(),
			}
		}

		// tick the loop until it holds the set: a tick that nobody takes within waitBound (fake time) fails the test by
		deadline := time.NewTimer(waitBound)
		defer deadline.Stop()

		// name instead of by a count of ticks
		for {
			synctest.Wait()

			if state().held {
				break
			}

			select {
			case gate.ticks <- struct{}{}:
			case <-deadline.C:
				require.FailNow(t, "the loop did not take a tick: the set is not held")
			}
		}

		want := heldOutcome{held: true, members: 2, hasAt: true, loc: time.UTC}
		assert.Equal(t, want, state())

		before := source.Calls(segmenttest.OpContains)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)
		require.Equal(t, before, source.Calls(segmenttest.OpContains), "answered from the held set")
	})
}
