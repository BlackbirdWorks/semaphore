//go:build docker

package mongostore_test

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/mongoreal"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// noiseDocuments is the number of inserts into a collection that nobody reads.
const noiseDocuments = 10_000

// realWatch is a store whose watch runs against a real server; the events are a channel.
type realWatch struct {
	store  *mongostore.Store
	logs   *slogutil.ObservedLogs
	events chan struct{}
	waits  chan time.Duration
	done   chan struct{}
	admin  *mongoreal.Server
	coll   string
}

// startRealWatch makes the collection (one flag, a), reads it once and runs the watch. The pause between two streams
// reports its length on waits, and the test lets it pass at once.
func startRealWatch(t *testing.T, srv *mongoreal.Server, coll string) *realWatch {
	t.Helper()

	_, err := srv.Admin.Database(database).Collection(coll).InsertOne(t.Context(), flagDoc(1, "a"))
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	watch := &realWatch{
		logs: logs, events: make(chan struct{}, 64), waits: make(chan time.Duration, 8), done: make(chan struct{}),
		coll: coll, admin: srv,
	}

	watch.store = storeOn(t, srv.URI, func(cfg *mongostore.Config) {
		cfg.Wait = func(ctx context.Context, d time.Duration, _ <-chan struct{}) error {
			select {
			case watch.waits <- d:
			default:
			}

			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			default:
				return nil
			}
		}
	})

	_, err = read(t.Context(), watch.store, coll+".json", "")
	require.NoError(t, err)

	ctx, stop := context.WithCancel(logctx.With(t.Context(), logger))

	go func() {
		defer close(watch.done)

		watch.store.Watch(ctx, func() {
			select {
			case watch.events <- struct{}{}:
			default:
			}
		})
	}()

	t.Cleanup(func() {
		stop()
		waitFor(t, watch.done, "the watch ends")
	})

	return watch
}

// settle waits for the stream to be open: its start is told as one event, and the pass that it asks for is a read.
func (w *realWatch) settle(t *testing.T) {
	t.Helper()

	waitFor(t, w.events, "the start of the stream is told")
}

// insert adds the flag to the collection, and returns the time that the watch took to tell of it.
func (w *realWatch) insert(t *testing.T, id int, name string) time.Duration {
	t.Helper()

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	start := time.Now()

	_, err := w.admin.Admin.Database(database).Collection(w.coll).InsertOne(t.Context(), flagDoc(id, name))
	require.NoError(t, err)

	waitFor(t, w.events, "the change is told")

	return time.Since(start)
}

// The change stream of a real single-node replica set: a change is told at once (the poll is not involved: the store
// has none), and a collection that is dropped and made again is told both times. The pass that an event asks for reads
// the collection as it is then.
func TestMongoStore_RealReplicaSet_Watch(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-rs", true)
	t.Logf("server %s", srv.Version(t))

	scenarios := []struct {
		run  func(t *testing.T, srv *mongoreal.Server)
		name string
	}{
		{name: "a change is told at once", run: scenarioRealChange},
		{name: "a collection that is dropped and made again", run: scenarioRealDropped},
		{name: "a collection that is renamed over the served one", run: scenarioRealRename},
		{name: "the events of other collections stay on the server", run: scenarioRealFilter},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			scenario.run(t, srv)
		})
	}
}

func scenarioRealChange(t *testing.T, srv *mongoreal.Server) {
	t.Helper()

	watch := startRealWatch(t, srv, "change")
	watch.settle(t)

	latency := watch.insert(t, 2, "b")
	t.Logf("nudge latency %s", latency)

	got, err := read(t.Context(), watch.store, "change.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(got.Bytes))
	assert.Equal(t, mongostore.WatchWatching, watch.store.WatchStatus().State)
}

// A stream that the server cuts is opened again. It has a server of its own: the sessions of every client are ended.
func TestMongoStore_RealReplicaSet_StreamCut(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-cut", true)

	watch := startRealWatch(t, srv, "cut")
	watch.settle(t)

	watch.insert(t, 2, "b")

	// the server ends every session, and with them the cursor of the stream
	srv.KillSessions(t)

	// the stream is open again, at its token or at the current state: the next change is told (the first insert may
	// be told by the start of a new stream, the second one only by an open stream)
	watch.insert(t, 3, "c")
	watch.insert(t, 4, "d")

	got, err := read(t.Context(), watch.store, "cut.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{},"c":{},"d":{}}`, string(got.Bytes))
	assert.Equal(t, mongostore.WatchWatching, watch.store.WatchStatus().State)
}

func scenarioRealDropped(t *testing.T, srv *mongoreal.Server) {
	t.Helper()

	watch := startRealWatch(t, srv, "dropped")
	watch.settle(t)

	require.NoError(t, srv.Admin.Database(database).Collection("dropped").Drop(t.Context()))
	waitFor(t, watch.events, "the drop is told")

	_, err := read(t.Context(), watch.store, "dropped.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound, "a dropped collection is not an empty one")

	watch.insert(t, 1, "back")

	got, err := read(t.Context(), watch.store, "dropped.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"back":{}}`, string(got.Bytes))
}

func scenarioRealRename(t *testing.T, srv *mongoreal.Server) {
	t.Helper()

	watch := startRealWatch(t, srv, "published")
	watch.settle(t)

	_, err := srv.Admin.Database(database).Collection("staged").InsertOne(t.Context(), flagDoc(1, "fresh"))
	require.NoError(t, err)

	// a temporary collection is loaded and renamed over the served one: the only event of the target is the rename
	err = srv.Admin.Database("admin").RunCommand(t.Context(), bson.D{
		{Key: "renameCollection", Value: database + ".staged"},
		{Key: "to", Value: database + ".published"},
		{Key: "dropTarget", Value: true},
	}).Err()
	require.NoError(t, err)

	waitFor(t, watch.events, "the rename is told")

	got, err := read(t.Context(), watch.store, "published.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"fresh":{}}`, string(got.Bytes))
}

func scenarioRealFilter(t *testing.T, srv *mongoreal.Server) {
	t.Helper()

	watch := startRealWatch(t, srv, "filtered")
	watch.settle(t)

	noise := srv.Admin.Database(database).Collection("noise")
	docs := make([]any, 0, noiseDocuments)

	for i := range noiseDocuments {
		docs = append(docs, flagDoc(i, "n"+strconv.Itoa(i)))
	}

	_, err := noise.InsertMany(t.Context(), docs)
	require.NoError(t, err)

	watch.insert(t, 2, "b") // the event of the served collection comes after the ten thousand of the other one

	status := watch.store.WatchStatus()
	assert.Equal(t, uint64(1), status.Received, "the events of the other collection never left the server")
	assert.Equal(t, mongostore.WatchWatching, status.State)
}

// A real standalone server has no change streams: the watch is one warning and the state "not-available", and the reads
// go on.
func TestMongoStore_RealStandalone_Watch(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-sa", false)
	watch := startRealWatch(t, srv, "plain")

	pause := waitPause(t, watch.waits, "the first pause")
	assert.GreaterOrEqual(t, pause, 150*time.Second, "the pause is the long one: half of five minutes at the least")

	status := watch.store.WatchStatus()
	assert.Equal(t, mongostore.WatchNotAvailable, status.State)
	assert.Equal(t, mongostore.WatchReasonStandalone, status.Reason)

	warnings := 0

	for _, entry := range watch.logs.All() {
		if entry.Level == slog.LevelWarn {
			warnings++
		}
	}

	assert.Equal(t, 1, warnings)

	got, err := read(t.Context(), watch.store, "plain.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(got.Bytes))
}
