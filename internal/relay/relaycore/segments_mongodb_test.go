package relaycore_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// mongoSegments is the segments file of the rows: the members are the _id of the collection beta, its version is the
// document beta of the collection versions.
const mongoSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    connection: mongo\n" +
	"    key: beta\n    version: {key: versions/beta, interval: 100ms}\n"

// segmentGate steps the loop of the version keys: it waits for the test to send a tick.
type segmentGate struct{ ticks chan struct{} }

func (g segmentGate) wait(ctx context.Context, _ time.Duration) error {
	select {
	case <-g.ticks:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("segment wait: %w", context.Cause(ctx))
	}
}

// tickUntil ticks the loop until the condition holds, at most a bounded number of ticks.
func (g segmentGate) tickUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), waitBound)
	defer cancel()

	for !cond() {
		select {
		case g.ticks <- struct{}{}:
		case <-ctx.Done():
			require.FailNow(t, "overdue", what)
		}
	}
}

// writeSegment writes the members of the segment beta and moves its version.
func writeSegment(srv *mongofake.Server, version int, ids ...string) {
	docs := make([]bson.D, 0, len(ids))
	for _, id := range ids {
		docs = append(docs, bson.D{{Key: fieldID, Value: id}})
	}

	srv.Set(mongoDB, segBeta, docs...)
	srv.Set(
		mongoDB,
		"versions",
		bson.D{{Key: fieldID, Value: segBeta}, {Key: fieldVersion, Value: strconv.Itoa(version)}},
	)
}

// segmentsRelay starts a relay whose flag set uses the segment beta of a mongodb connection at the URI; the loop of the
// version keys is stepped by the gate.
func segmentsRelay(t *testing.T, uri string) (*rig, segmentGate) {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)
	put("segments/s.yaml", []byte(mongoSegments))
	put("flags/a.yaml", []byte(flagName+":\n  variations: {on: 1, off: 0}\n  targeting:\n"+
		"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"))
	put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
		"segments:\n  - {key: segments/s.yaml}\n"))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL, mongoURIEnv: uri})
	deps, harness := newDeps(t, opts)
	gate := segmentGate{ticks: make(chan struct{})}
	deps.SegmentWait = gate.wait

	doc := "version: 2\nconnections:\n  mongo:\n    type: mongodb\n    database: " + mongoDB + "\n" +
		"    uri: {fromEnv: " + mongoURIEnv + "}\n  files: {type: file, path: " + dir + "}\n" + controlDoc("files", "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	// the evaluations of the rows are events for the exporter of the harness, which holds 256: drain them
	go func() {
		for {
			select {
			case <-harness.exports.got:
			case <-t.Context().Done():
				return
			}
		}
	}()

	return harness, gate
}

// A dynamic segment on a mongodb connection: the members are served, a change of the version is read, and a collection
// that is dropped keeps the members that were loaded (the status says so) until it is back.
func TestE2E_SegmentsMongoDB(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	writeSegment(srv, 1, "user")

	harness, gate := segmentsRelay(t, srv.URI())

	isMember := func() bool {
		got, _ := harness.value("key-one")

		return got == 1
	}
	isStale := func() bool { return harness.core.Status().Segments.Bindings.Connections[0].Stale > 0 }

	gate.tickUntil(t, "the members are loaded", isMember)

	// the members change with the version: the old member is out
	writeSegment(srv, 2, "other")
	gate.tickUntil(t, "the new members are served", func() bool { return !isMember() })

	writeSegment(srv, 3, "user")
	gate.tickUntil(t, "the member is back", isMember)

	// the collection is dropped and its version moves: the members stay served, and the set is stale
	srv.Drop(mongoDB, segBeta)
	srv.Set(mongoDB, "versions", bson.D{{Key: fieldID, Value: segBeta}, {Key: fieldVersion, Value: "4"}})
	gate.tickUntil(t, "the set is stale", isStale)
	assert.True(t, isMember(), "the members that were loaded stay served")

	// the collection is back: the set is current again
	writeSegment(srv, 5, "user", "carol")
	gate.tickUntil(t, "the set is current", func() bool { return !isStale() })
	gate.tickUntil(t, "the member is served from the new set", isMember)
}
