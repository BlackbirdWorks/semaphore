package relaycore_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

var errAwaitDown = errors.New("the store is down")

// awaitRow is one start of a relay with a snapshot segment that a flag uses.
type awaitRow struct {
	// inProcess turns server.inProcessEvaluation on; public leaves the flag set without an API key; down makes the
	// dial of the store fail.
	inProcess, public, down bool
	// want is the number of snapshot segments the readiness waits for while the store holds the first pull back.
	want int
}

// downKind is a kind of segment store whose dial always fails.
type downKind struct{ memoryKind }

func (downKind) Plan(_ *bootstrap.Connection, _ *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{Dial: func(context.Context) (segmentstore.Handle, error) { return nil, errAwaitDown }}
}

// The readiness of a relay waits, with in-process evaluation on, for the snapshot segments that its inlined flags use:
// the count falls to zero only once the first pull is in and the flag sets are built with the members, and the
// configuration answer of that moment already carries the member. It never waits with the setting off, for a flag that
// is refused for another reason (a public flag set), or for a store whose dial failed.
func TestSegments_SnapshotSegmentsHoldTheReadiness(t *testing.T) {
	t.Parallel()

	rows(t, map[string]awaitRow{
		"on":     {inProcess: true, want: 1},
		"off":    {},
		"public": {inProcess: true, public: true},
		"down":   {inProcess: true, down: true},
	}, runAwaitRow)
}

// runAwaitRow starts a relay with the row and follows its readiness count.
func runAwaitRow(t *testing.T, row awaitRow) {
	t.Helper()

	source := segmenttest.NewMemorySource(map[string][]string{"audience": {"alice"}})
	release := make(chan struct{})

	source.SetMembersHook(func(string, int) { <-release })

	opts := secretOptions(nil)
	dir := t.TempDir()
	put := filePut(t, dir)
	put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
		"  - {name: audience, connection: store, mode: snapshot}\n"))
	put("flags/a.yaml", []byte(flagName+":\n  variations: {on: 1, off: 0}\n  targeting:\n"+
		"    - {name: m, query: 'targetingKey in segment(\"audience\")', variation: on}\n  defaultRule: {variation: off}\n"))

	keys := "apiKeys: [key-one]\n"
	if row.public {
		keys = publicSetYAML
	}

	put("flagsets/one.yaml", []byte("name: one\n"+keys+"flags:\n  - {key: flags/a.yaml}\n"+
		"segments:\n  - {key: segments/s.yaml}\n"))

	deps, harness := newBubbleDeps(t, opts)
	deps.SegmentKinds = []segmentstore.Kind{memoryKind{source: source}}

	if row.down {
		deps.SegmentKinds = []segmentstore.Kind{downKind{memoryKind{source: source}}}
	}

	gate := segmentGate{ticks: make(chan struct{})}
	deps.SegmentWait = gate.wait

	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
		"  store: {type: redis, addresses: [\"127.0.0.1:1\"]}\n" +
		quietTail("    - {connection: "+connName+", prefix: flagsets/}\n", "")
	if row.inProcess {
		doc += "server:\n  inProcessEvaluation: true\n"
	}

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	// the first tick of the loop starts the pull, which the hook holds
	offer(gate)
	synctest.Wait()

	assert.Equal(t, row.want, harness.core.Status().Segments.AwaitedSnapshots, "while the pull is held back")

	close(release)

	// ticks until the first pull is in and the flag set is built with the members: the loop of the segments takes a
	// tick when it has no pass to start, and the count falls when the rebuild is served
	awaited := func() int { return harness.core.Status().Segments.AwaitedSnapshots }

	for tries := 0; awaited() > 0; tries++ {
		require.Less(t, tries, 1000, "the first pull and the rebuild did not come")
		synctest.Wait()
		offer(gate)
	}

	synctest.Wait()
	assert.Zero(t, awaited(), "after the first pull and the rebuild")

	if row.inProcess && !row.public && !row.down {
		set := harness.core.Holder().Load().FlagSets["one"]
		inlined, refusal := set.InProcess(flagName)
		require.Empty(t, refusal)
		require.NotNil(t, inlined)
		assert.Contains(t, *inlined.GetRules()[0].Query, "alice")
	}
}

// offer gives the loop of the segments one tick if it takes one within a moment of fake time.
func offer(gate segmentGate) {
	select {
	case gate.ticks <- struct{}{}:
	case <-time.After(time.Second):
	}
}
