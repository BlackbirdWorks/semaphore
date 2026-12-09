package mongostore_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	// halfJitter makes the pauses 3/4 of their base: delay times (0.5 + 0.5 * 0.5).
	halfJitter = 0.5
	// waitBound bounds every wait of the tests for a signal; it is a failure bound, never a pause.
	waitBound = time.Minute

	opInsert = "insert"
)

// rig is a watch that the test steps: the pause between two streams waits for the test, and the events are a channel.
type rig struct {
	srv     *mongofake.Server
	store   *mongostore.Store
	logs    *slogutil.ObservedLogs
	events  chan struct{}
	waits   chan time.Duration
	proceed chan struct{}
	done    chan struct{}
	stop    context.CancelFunc
}

// replicaSet makes the fake a server that serves change streams.
func replicaSet(srv *mongofake.Server) { srv.EnableChangeStreams() }

// startWatch runs the watch of a store on a fake. A pause waits for the test twice: it reports its length on waits and
// goes on when the test sends on proceed, so that the test arranges the server in between. The collection "flags"
// holds the flag a and the store has read it once, so the watch tells about it.
func startWatch(t *testing.T, prep ...func(*mongofake.Server)) *rig {
	t.Helper()

	srv := mongofake.New(t)
	srv.Set(database, collection, flagDoc(1, "a"))

	for _, arrange := range prep {
		arrange(srv)
	}

	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	r := &rig{
		srv: srv, logs: logs, events: make(chan struct{}, 64), waits: make(chan time.Duration),
		proceed: make(chan struct{}), done: make(chan struct{}),
	}

	r.store = storeOn(t, srv.URI(), func(cfg *mongostore.Config) {
		cfg.Jitter = func() float64 { return halfJitter }
		cfg.Wait = func(ctx context.Context, d time.Duration, _ <-chan struct{}) error {
			select {
			case r.waits <- d:
			case <-ctx.Done():
				return context.Cause(ctx)
			}

			select {
			case <-r.proceed:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
	})

	_, err := read(t.Context(), r.store, keyFlags, "")
	require.NoError(t, err)

	ctx, stop := context.WithCancel(logctx.With(t.Context(), logger))
	r.stop = stop

	go func() {
		defer close(r.done)

		r.store.Watch(ctx, func() {
			select {
			case r.events <- struct{}{}:
			default:
			}
		})
	}()

	t.Cleanup(func() {
		stop()
		waitFor(t, r.done, "the watch ends")
	})

	return r
}

// waitFor waits for a signal for at most waitBound, and fails at the missing signal.
func waitFor(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), waitBound)
	defer cancel()

	select {
	case <-signal:
	case <-ctx.Done():
		require.FailNow(t, "overdue", what)
	}
}

// waitPause waits for the length of a pause of the watch.
func waitPause(t *testing.T, pauses <-chan time.Duration, what string) time.Duration {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), waitBound)
	defer cancel()

	select {
	case d := <-pauses:
		return d
	case <-ctx.Done():
		require.FailNow(t, "overdue", what)
	}

	return 0
}

// opened waits for the next stream to be open at the server.
func (r *rig) opened(t *testing.T) {
	t.Helper()

	waitFor(t, r.srv.StreamOpened(), "a stream is open")
}

// event waits for the next change that the watch tells.
func (r *rig) event(t *testing.T) {
	t.Helper()

	waitFor(t, r.events, "an event")
}

// pause waits for the watch to pause, and returns the length of the pause: the watch is stopped at that point.
func (r *rig) pause(t *testing.T) time.Duration {
	t.Helper()

	return waitPause(t, r.waits, "a pause")
}

// resume ends the pause the watch is in.
func (r *rig) resume(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), waitBound)
	defer cancel()

	select {
	case r.proceed <- struct{}{}:
	case <-ctx.Done():
		require.FailNow(t, "overdue", "the watch could go on")
	}
}

// warnings counts the warnings that the watch logged.
func warnings(logs *slogutil.ObservedLogs) int {
	count := 0

	for _, entry := range logs.All() {
		if entry.Level == slog.LevelWarn {
			count++
		}
	}

	return count
}

func TestMongoStore_Watch_Changes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change    func(*mongofake.Server)
		wantErr   error
		name      string
		wantFlags string
	}{
		{
			name:      "a document is added",
			change:    func(srv *mongofake.Server) { srv.Set(database, collection, flagDoc(1, "a"), flagDoc(2, "b")) },
			wantFlags: `{"a":{},"b":{}}`,
		},
		{
			name:      "the collection is emptied",
			change:    func(srv *mongofake.Server) { srv.Set(database, collection) },
			wantFlags: `{}`,
		},
		{
			name:    "the collection is dropped",
			change:  func(srv *mongofake.Server) { srv.Drop(database, collection) },
			wantErr: objectstore.ErrNotFound,
		},
		{
			name: "another collection changes first",
			change: func(srv *mongofake.Server) {
				srv.Set(database, "other", flagDoc(1, "x"))
				srv.Set(database, collection, flagDoc(1, "a"), flagDoc(2, "c"))
			},
			wantFlags: `{"a":{},"c":{}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, replicaSet)
			r.opened(t)
			r.event(t) // the start of a stream is told: what changed before it is not known

			tt.change(r.srv)
			r.event(t)

			got, err := read(t.Context(), r.store, keyFlags, "")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, tt.wantFlags, string(got.Bytes))
			assert.Equal(
				t,
				uint64(2),
				r.store.WatchStatus().Events,
				"the start and the change, and nothing for another collection",
			)
			assert.Equal(t, mongostore.WatchWatching, r.store.WatchStatus().State)
		})
	}
}

func TestMongoStore_Watch_Resume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		kill      func(*mongofake.Server)
		name      string
		wantPause bool
	}{
		{
			// the driver resumes the stream itself from the token: no pass is asked for
			name: "a stream that is killed resumes at its token", kill: (*mongofake.Server).KillStreams,
		},
		{
			// the history is gone: the resume is refused, the next stream starts now, and a pass is asked for
			name: "a history that is lost starts again and asks for a pass",
			kill: func(srv *mongofake.Server) {
				srv.ForgetEvents()
				srv.KillStreams()
			},
			wantPause: true,
		},
		{
			name: "an invalidated stream starts again and asks for a pass",
			kill: func(srv *mongofake.Server) { srv.Emit(database, "", "invalidate") }, wantPause: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, replicaSet)
			r.opened(t)
			r.event(t)

			// one event is read, so that the stream has a token to resume at
			r.srv.Emit(database, collection, opInsert)
			r.event(t)

			tt.kill(r.srv)

			if tt.wantPause {
				assert.Equal(t, time.Second*3/4, r.pause(t), "the pause after a stream that did work is the base")
				r.resume(t)
				r.opened(t)
				r.event(t)
			} else {
				r.opened(t) // the driver opens the stream again at the token
			}

			// the new stream is a working one
			r.srv.Emit(database, collection, opInsert)
			r.event(t)

			assert.Equal(t, mongostore.WatchWatching, r.store.WatchStatus().State)
			assert.Equal(t, 2, r.srv.StreamsOpened(), "the first stream, and the one that took over")
		})
	}
}

func TestMongoStore_Watch_NotWatching(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange     func(*mongofake.Server)
		name        string
		wantState   string
		wantReason  string
		wantPause   time.Duration
		wantWarning int
	}{
		{
			name: "a standalone server has no change streams", arrange: func(*mongofake.Server) {},
			wantState: mongostore.WatchNotAvailable, wantReason: mongostore.WatchReasonStandalone,
			wantPause: 225 * time.Second, wantWarning: 1,
		},
		{
			name: "a user without the privilege",
			arrange: func(srv *mongofake.Server) {
				srv.EnableChangeStreams()
				srv.InjectOn("aggregate", mongofake.FaultUnauthorized)
			},
			wantState: mongostore.WatchPollingOnly, wantReason: mongostore.WatchReasonForbidden,
			wantPause: 225 * time.Second, wantWarning: 1,
		},
		{
			name: "a server that fails",
			arrange: func(srv *mongofake.Server) {
				srv.EnableChangeStreams()
				srv.InjectOn("aggregate", mongofake.FaultError)
			},
			wantState: mongostore.WatchRetrying, wantReason: mongostore.WatchReasonUnavailable,
			wantPause: time.Second * 3 / 4, wantWarning: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, tt.arrange)

			assert.Equal(t, tt.wantPause, r.pause(t))

			status := r.store.WatchStatus()
			assert.Equal(t, tt.wantState, status.State)
			assert.Equal(t, tt.wantReason, status.Reason)
			assert.Equal(t, 1, warnings(r.logs))

			// a second attempt that fails the same way is the same outage: no second warning
			r.resume(t)
			r.pause(t)

			assert.Equal(t, tt.wantWarning, warnings(r.logs))

			// the polling goes on: a read still works
			got, err := read(t.Context(), r.store, keyFlags, "")
			require.NoError(t, err)
			assert.JSONEq(t, `{"a":{}}`, string(got.Bytes))
		})
	}
}

func TestMongoStore_Watch_Recovers(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet, func(srv *mongofake.Server) { srv.InjectOn("aggregate", mongofake.FaultError) })

	r.pause(t)
	assert.Equal(t, mongostore.WatchRetrying, r.store.WatchStatus().State)

	r.srv.InjectOn("aggregate", mongofake.FaultNone)
	r.resume(t)
	r.opened(t)
	r.event(t)

	r.srv.Emit(database, collection, opInsert)
	r.event(t)

	assert.Equal(t, mongostore.WatchWatching, r.store.WatchStatus().State)
	assert.Equal(t, uint64(1), r.store.WatchStatus().Streams)
}

func TestMongoStore_Watch_Stops(t *testing.T) {
	t.Parallel()

	tests := []struct {
		end  func(*rig)
		name string
	}{
		{name: "the context ends", end: func(r *rig) { r.stop() }},
		{name: "the store is closed", end: func(r *rig) { require.NoError(t, r.store.Close(context.Background())) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, replicaSet)
			r.opened(t)
			r.event(t)

			tt.end(r)
			waitFor(t, r.done, "the watch ends")

			assert.Equal(t, mongostore.WatchStopped, r.store.WatchStatus().State)
		})
	}
}

func TestMongoStore_Watch_AfterClose(t *testing.T) {
	t.Parallel()

	store := storeOn(t, mongofake.New(t).URI(), nil)
	require.NoError(t, store.Close(context.Background()))

	done := make(chan struct{})

	go func() {
		defer close(done)

		store.Watch(t.Context(), func() {})
	}()

	waitFor(t, done, "a watch of a closed store returns")
	assert.Equal(t, mongostore.WatchStarting, store.WatchStatus().State)
}

func TestMongoStore_WatchStatus_Starting(t *testing.T) {
	t.Parallel()

	store := storeOn(t, mongofake.New(t).URI(), nil)

	assert.Equal(t, mongostore.WatchStatus{State: mongostore.WatchStarting}, store.WatchStatus())
}

func TestMongoStore_Watch_EventsAreHints(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet)
	r.opened(t)
	r.event(t)

	// a late or repeated event is one more pass, never an older state: the pass reads the collection as it is
	r.srv.Set(database, collection, flagDoc(1, "a"), flagDoc(2, "b"))
	r.event(t)
	r.srv.Emit(database, collection, opInsert)
	r.event(t)

	got, err := read(t.Context(), r.store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(got.Bytes))
}

// A collection that is renamed over a collection that the store reads is a change of it (the way to publish a flag set
// by loading a temporary collection), and so is the rename of it away: it is not there any more.
func TestMongoStore_Watch_Rename(t *testing.T) {
	t.Parallel()

	tests := []struct {
		rename    func(*mongofake.Server)
		wantErr   error
		name      string
		wantFlags string
	}{
		{
			name: "a temporary collection is renamed over the served one",
			rename: func(srv *mongofake.Server) {
				srv.Set(database, "tmp", flagDoc(1, "new"))
				srv.Rename(database, "tmp", collection)
			},
			wantFlags: `{"new":{}}`,
		},
		{
			name:    "the served collection is renamed away",
			rename:  func(srv *mongofake.Server) { srv.Rename(database, collection, "old") },
			wantErr: objectstore.ErrNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, replicaSet)
			r.opened(t)
			r.event(t)

			tt.rename(r.srv)
			r.event(t)

			got, err := read(t.Context(), r.store, keyFlags, "")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, tt.wantFlags, string(got.Bytes))
		})
	}
}

// The server sends only the events of the collections that the store reads, and nothing of the documents: the events of
// the others do not cross the wire.
func TestMongoStore_Watch_ServerSideFilter(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet)
	r.opened(t)
	r.event(t)

	for range 100 {
		r.srv.Emit(database, "unrelated", opInsert)
	}

	r.srv.Set(database, collection, flagDoc(1, "a"), flagDoc(2, "b"))
	r.event(t)

	assert.Equal(t, 1, r.srv.EventsDelivered(), "the one event of the collection that is read")
	assert.Equal(t, uint64(1), r.store.WatchStatus().Received)
}

// A collection that the store reads after the stream is open is added to the stream: it is opened again at its token
// with a pipeline that names it, and a change of the new collection is told.
func TestMongoStore_Watch_NewCollection(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet)
	r.opened(t)
	r.event(t)

	r.srv.Set(database, "second", flagDoc(1, "x"))

	_, err := read(t.Context(), r.store, "second.json", "")
	require.NoError(t, err)

	r.opened(t) // the stream of the new pipeline

	r.srv.Set(database, "second", flagDoc(1, "x"), flagDoc(2, "y"))
	r.event(t)

	got, err := read(t.Context(), r.store, "second.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{},"y":{}}`, string(got.Bytes))
	assert.Equal(t, uint64(2), r.store.WatchStatus().Streams)
}

// A server that closes every stream at once, without an error, is asked less and less often.
func TestMongoStore_Watch_StreamsThatEndAtOnce(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet, func(srv *mongofake.Server) { srv.EndStreamsAtOnce(true) })

	assert.Equal(t, time.Second*3/4, r.pause(t))
	assert.Equal(t, mongostore.WatchRetrying, r.store.WatchStatus().State)

	r.resume(t)

	assert.Equal(t, time.Second*3/2, r.pause(t), "the pause grew")
	assert.Equal(t, 1, warnings(r.logs), "one warning for the outage")
}

// A stream that lived ends the outage: the next outage warns again and its backoff starts at the floor.
func TestMongoStore_Watch_SecondOutage(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet, func(srv *mongofake.Server) { srv.InjectOn("aggregate", mongofake.FaultError) })

	assert.Equal(t, time.Second*3/4, r.pause(t))
	assert.Equal(t, 1, warnings(r.logs))

	r.srv.InjectOn("aggregate", mongofake.FaultNone)
	r.resume(t)
	r.opened(t)
	r.event(t)

	// the stream lives: it gives an event
	r.srv.Emit(database, collection, opInsert)
	r.event(t)

	// a second outage: the stream is cut and cannot be opened again
	r.srv.InjectOn("aggregate", mongofake.FaultError)
	r.srv.KillStreams()

	assert.Equal(t, time.Second*3/4, r.pause(t), "the backoff starts again")
	assert.Equal(t, 2, warnings(r.logs), "the second outage is said too")
}

// A server that does not answer the close of a stream does not hold the watch: the close is bounded.
func TestMongoStore_Watch_CloseIsBounded(t *testing.T) {
	t.Parallel()

	r := startWatch(t, replicaSet)
	r.opened(t)
	r.event(t)

	hold := make(chan struct{})

	r.srv.Hold(func(ctx context.Context) error {
		select {
		case <-hold:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})
	t.Cleanup(func() { close(hold) })

	r.stop()
	waitFor(t, r.done, "the watch ends although the server holds the close")
}

// A panic inside the pause or jitter callback of a watch is recovered by panicguard, logged, and transitions the watch
// cleanly to WatchStopped without crashing the goroutine.
func TestMongoStore_Watch_PausePanicRecovered(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collection, flagDoc(1, "a"))

	store := storeOn(t, srv.URI(), func(cfg *mongostore.Config) {
		cfg.Wait = func(context.Context, time.Duration, <-chan struct{}) error {
			panic("wait callback panic")
		}
	})

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx, stop := context.WithCancel(logctx.With(t.Context(), logger))
	done := make(chan struct{})

	go func() {
		defer close(done)

		store.Watch(ctx, func() {})
	}()

	require.Eventually(t, func() bool {
		for _, entry := range logs.All() {
			if entry.Level == slog.LevelError {
				return true
			}
		}

		return false
	}, 5*time.Second, 20*time.Millisecond, "recovered panic is logged at error level")

	stop()
	waitFor(t, done, "watch exits cleanly when cancelled after recovered panic")
	assert.Equal(t, mongostore.WatchStopped, store.WatchStatus().State)
}
