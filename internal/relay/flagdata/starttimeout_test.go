package flagdata_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// laterPassBound is the default bound of one pass for the poll interval of startUp: five intervals.
const laterPassBound = 5 * 24 * time.Hour

// The start deadline reaches the requests of the FIRST pass of a source and no later one: a request of the first pass
// carries the one deadline of the start (the same for every request), a request of a later pass carries its own pass
// bound instead. The source reads what is listed (list and get) in the first row, and a named key (get only) in the
// second.
func TestStartup_OnlyTheFirstPassCarriesTheDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		spec polling.SourceSpec
	}{
		{name: "a listed prefix", spec: placeOf(connA, dirSets)},
		{name: "a named key", spec: polling.SourceSpec{Connection: connA, Key: dirSets + "team.yaml"}},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))

				rig := startUp(t, map[string]*heldStore{connA: store}, []polling.SourceSpec{tcase.spec})

				first := store.requests()
				require.NotEmpty(t, first)

				// every request of the first pass carries the one deadline of the start: a listing and a read of an
				// object alike. (The pass waits a quarter of the time left for one object, but that is the wait of the
				// pass, not a limit of the request: see the polling tests.)
				for _, request := range first {
					assert.Equal(
						t,
						begin.Add(startBound),
						request.deadline,
						"the one deadline of the start: %s",
						request.kind,
					)
				}

				// a later pass carries its own pass bound, counted from when that pass began (the poll interval of the
				// rig is a day, so the default bound is five of them), for a listing and for a read of an object: never
				// the start deadline
				store.putAt("flags/a.yaml", flagFile(2), time.Now())
				time.Sleep(24 * time.Hour)
				synctest.Wait()

				later := store.requests()[len(first):]
				require.NotEmpty(t, later)

				kinds := map[string]bool{}

				for _, request := range later {
					kinds[request.kind] = true

					assert.Equal(t, begin.Add(24*time.Hour+laterPassBound), request.deadline,
						"the pass bound, counted from the begin of that pass: %s", request.kind)
				}

				assert.True(t, kinds[kindGet], "a read of an object was made in the later pass")

				rig.stop()
			})
		})
	}
}

// A poll after the start that takes longer than the start timeout (and less than any request timeout) succeeds: the
// start context is gone.
func TestStartup_SlowPollAfterTheStartIsNotCut(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		specs := []polling.SourceSpec{placeOf(connA, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: store}, specs)
		require.True(t, rig.cons.Status().Ready)

		generation := rig.cons.Status().Generation

		// the changed file is read by requests that each take twice the start timeout
		store.putAt("flags/a.yaml", flagFile(5), time.Now())
		store.delay.Store(int64(2 * startBound))
		time.Sleep(24*time.Hour + 30*startBound)
		synctest.Wait()

		status := rig.cons.Status()
		assert.Greater(t, status.Generation, generation, "the slow poll was applied")
		assert.Empty(t, status.Incomplete)
		assert.False(t, status.StartTimedOut)

		rig.stop()
	})
}

// A start that completes early leaves nothing behind: when the deadline would have passed the status is unchanged, and
// nothing says that the start timed out.
func TestStartup_EarlyStartIsNeverATimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		rig := startUp(t, map[string]*heldStore{connA: store}, []polling.SourceSpec{placeOf(connA, dirSets)})

		require.True(t, rig.cons.Status().Ready)

		generation := rig.cons.Status().Generation

		time.Sleep(2 * startBound)
		synctest.Wait()

		status := rig.cons.Status()
		assert.True(t, status.Ready)
		assert.False(t, status.StartTimedOut)
		assert.Equal(t, generation, status.Generation)
		assert.NotContains(t, rig.logs.String(), "the start timeout is over")

		rig.stop()
	})
}

// A source that hangs is cut at exactly the start deadline, and the source that answered was served before: no time
// has passed when it is.
func TestStartup_HungSourceIsCutAtTheDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		fast := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		hung := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		hung.delay.Store(int64(time.Hour))

		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}
		rig := startUp(t, map[string]*heldStore{connA: fast, connB: hung}, specs)

		assert.Equal(t, []string{nameTeam}, rig.served(t), "the fast source was served at once")
		assert.False(t, rig.cons.Status().Ready)

		time.Sleep(startBound - time.Nanosecond)
		synctest.Wait()
		assert.False(t, rig.cons.Status().Ready, "not cut before the deadline")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.Equal(t, int32(1), rig.startFailed.Load())
		assert.True(t, status.StartTimedOut)
		assert.Equal(t, begin.Add(startBound), time.Now())
		require.Len(t, status.Incomplete, 1)
		assert.Contains(t, status.Incomplete[0].Source, connB)
		assert.Equal(t, []string{nameTeam}, rig.served(t))

		rig.stop()
	})
}

// A stop while a source hangs in its first pass is a stop: the run ends at once and nothing says that the start timed
// out.
func TestStartup_StopWhileASourceHangsIsNoStartTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hung := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		hung.delay.Store(int64(time.Hour))

		rig := startUp(t, map[string]*heldStore{connA: hung}, []polling.SourceSpec{placeOf(connA, dirSets)})
		rig.stop()

		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.False(t, status.StartTimedOut)
		assert.Empty(t, status.Incomplete)
	})
}

// A run that was stopped never records a start timeout, even when the deadline has passed and an event waits at the
// same instant as the stop: the select of the run picks among the ready cases at random, so it is tried many times.
func TestStartup_StopWithAPendingEventAfterTheDeadlineIsNoStartTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		for range 200 {
			cons := flagdata.New(&flagdata.Config{
				Applier:       &recorder{},
				Expected:      []flagsource.Scope{downScope()},
				StartDeadline: time.Now().Add(startBound),
			})
			events := make(chan flagsource.Event, 1)

			events <- flagsource.Event{Kind: flagsource.KindPass, Waiting: []flagsource.Scope{downScope()}}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			time.Sleep(startBound) // the deadline has passed

			require.NoError(t, cons.Run(ctx, events))

			status := cons.Status()
			require.False(t, status.StartTimedOut, "a stop is never a start timeout")
			require.False(t, status.Ready)
		}
	})
}

// A pass whose read the start deadline cut reaches the consumer at the bound, before its own timer is handled: the
// owner reads ONE error for that, the line of the start timeout with the cause, not that line and a second one of the
// source that says the same.
func TestStartup_ReadCutAtTheDeadlineIsReportedOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// the select of the run picks among the ready cases at random: the order of the two does not matter
		for range 50 {
			logs := &syncLogs{}
			failed := make(chan error, 1)
			cons := flagdata.New(&flagdata.Config{
				Applier:       &recorder{},
				Expected:      []flagsource.Scope{downScope()},
				StartDeadline: time.Now().Add(startBound),
				Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
				OnStartFailed: func(_ context.Context, err error) { failed <- err },
			})
			events := make(chan flagsource.Event, 1)

			events <- flagsource.Event{
				Kind: flagsource.KindPass,
				Incomplete: []flagsource.Incomplete{{
					Scope: downScope(), Reason: flagsource.ReasonTimeout,
					Detail: "the read took longer than the start deadline allowed",
				}},
			}

			time.Sleep(startBound) // the deadline has passed with the event unread

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})

			go func() {
				defer close(done)

				//nolint:errcheck // test checks concurrency or faults; return error not under test
				_ = cons.Run(ctx, events)
			}()

			synctest.Wait()

			var startErr *flagdata.StartError

			require.ErrorAs(t, <-failed, &startErr)

			cancel()
			<-done

			var errorLines []string

			for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
				if strings.Contains(line, `"level":"ERROR"`) {
					errorLines = append(errorLines, line)
				}
			}

			require.Len(t, errorLines, 1, "one error for one cause: %v", errorLines)
			assert.Contains(t, errorLines[0], "the start timeout is over and a flag source was never read")
			assert.Contains(t, errorLines[0], "the read took longer than the start deadline allowed")
		}
	})
}

// The start error and the line of the start timeout say the same for a source whose first read the deadline cut,
// whether the pass of that read reaches the consumer before the timer of the bound or after it: the source and its
// cause, once.
func TestStartup_ReadCutAtTheDeadlineSaysTheSameInBothOrders(t *testing.T) {
	t.Parallel()

	const (
		wantErr = "the start timeout is over and a flag source was never read: bucket-down/flagsets/" +
			"; bucket-down/flagsets/: timeout: the read took longer than the start deadline allowed"
		wantLog = `{"level":"ERROR","msg":"flag data: the start timeout is over and a flag source was never read: ` +
			`the relay is not ready","sources":["bucket-down/flagsets/"],"causes":[{"source":"bucket-down/flagsets/",` +
			`"reason":"timeout","detail":"the read took longer than the start deadline allowed"}]}`
	)

	cut := flagsource.Event{
		Kind: flagsource.KindPass,
		Incomplete: []flagsource.Incomplete{{
			Scope: downScope(), Reason: flagsource.ReasonTimeout,
			Detail: "no flag set file of the place could be read: the read took longer than the start deadline allowed",
		}},
	}

	tests := map[string]struct{ passFirst bool }{
		"the pass arrives before the timer": {passFirst: true},
		"the pass arrives after the timer":  {passFirst: false},
	}

	for name, tcase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				logs := &syncLogs{}
				failed := make(chan error, 1)
				cons := flagdata.New(&flagdata.Config{
					Applier:       &recorder{},
					Expected:      []flagsource.Scope{downScope()},
					StartDeadline: time.Now().Add(startBound),
					Logger:        slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{ReplaceAttr: dropTime})),
					OnStartFailed: func(_ context.Context, err error) { failed <- err },
				})
				events := make(chan flagsource.Event, 1)

				if tcase.passFirst {
					events <- cut
				}

				time.Sleep(startBound) // the deadline passes

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan struct{})

				go func() {
					defer close(done)

					//nolint:errcheck // test checks concurrency or faults; return error not under test
					_ = cons.Run(ctx, events)
				}()

				if !tcase.passFirst {
					// the run reaches the bound with nothing to read; the cut pass follows
					synctest.Wait()

					events <- cut
				}

				synctest.Wait()

				require.EqualError(t, <-failed, wantErr)

				cancel()
				<-done

				assert.JSONEq(t, wantLog, strings.TrimSpace(logs.String()))
			})
		})
	}
}

func dropTime(_ []string, attr slog.Attr) slog.Attr {
	if attr.Key == slog.TimeKey {
		return slog.Attr{}
	}

	return attr
}
