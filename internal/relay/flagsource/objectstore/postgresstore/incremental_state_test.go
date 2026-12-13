package postgresstore_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// backstop is the interval of the full read that the store uses when the setting gives none.
const backstop = 10 * time.Minute

// hasLine tells whether the log has a line of the level that holds the text.
func hasLine(logs fmtLogs, level, text string) bool { return countLines(logs, level, text) > 0 }

// fmtLogs is what a captured logger wrote.
type fmtLogs interface{ String() string }

// countLines counts the lines of the level that hold the text.
func countLines(logs fmtLogs, level, text string) int {
	count := 0

	for line := range strings.SplitSeq(logs.String(), "\n") {
		if strings.Contains(line, `"level":"`+level+`"`) && strings.Contains(line, text) {
			count++
		}
	}

	return count
}

// farClock moves the clock of the server past the update times of the tests, so that none of them is in its future.
func farClock(env *rig) { env.srv.SetClock(baseMs + 30*minute) }

func TestStore_Get_BackstopDefaultIsTenMinutes(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.env.advance(backstop - time.Millisecond)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 1, env.stats(t).FullPasses, "a delta just before the interval")
	assert.Equal(t, 1, env.stats(t).DeltaPasses)

	env.env.advance(time.Millisecond)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 2, env.stats(t).FullPasses, "the full read at ten minutes")
}

// What a delta cannot see is served at the backstop: an update committed after a long writer transaction stamped it
// before the window, and a restore that brings back older update times with the same number of rows.
func TestStore_Get_BackstopHealsWhatADeltaCannotSee(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantServed string
		heldAt     int64
		writtenAt  int64
		// older: the written state is older than the held one, so it is served once the stale grace has passed
		older bool
	}{
		{
			name: "a long writer transaction: the stamp is before the window", heldAt: baseMs,
			writtenAt: baseMs + minute, wantServed: `{"x":{"v":"2"},"y":{}}`,
		},
		{
			name: "a restore: older stamps, same count, other content", heldAt: baseMs + 5*minute,
			writtenAt: baseMs + minute, wantServed: `{"x":{"v":"2"},"y":{}}`, older: true,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			env := newRig(t, pgfake.StampTrigger)
			farClock(env)
			env.put("x", `{"v":"1"}`, tcase.heldAt)
			env.put("y", `{}`, baseMs+10*minute)

			_, err := env.get(t.Context())
			require.NoError(t, err)

			env.put("x", `{"v":"2"}`, tcase.writtenAt)

			_, err = env.get(t.Context())
			require.ErrorIs(t, err, objectstore.ErrNotModified, "the delta does not see it")

			env.env.advance(backstop - time.Millisecond)

			_, err = env.get(t.Context())
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			env.env.advance(time.Millisecond)

			if tcase.older {
				_, err = env.get(t.Context())
				require.ErrorIs(t, err, objectstore.ErrNotModified, "older than held: held back")
				env.env.advance(deltaset.DefaultStaleGrace)
			}

			got, err := env.get(t.Context())
			require.NoError(t, err)
			assert.JSONEq(t, tcase.wantServed, string(got.Bytes))
			assert.False(t, hasLine(env.logs, "WARN", "update time"), "a restore is no broken trigger")
		})
	}
}

func TestStore_Get_ProbeIsStrict(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		stamping pgfake.Stamping
	}{
		{name: "a trigger for the replica role only", stamping: pgfake.StampReplicaTrigger},
		{name: "a trigger with a column list", stamping: pgfake.StampColumnListTrigger},
		{name: "a trigger with a WHEN condition", stamping: pgfake.StampWhenTrigger},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			env := newRig(t, tcase.stamping)
			env.put(flagA, `{"v":"1"}`, baseMs)

			_, err := env.get(t.Context())
			require.NoError(t, err)
			assert.True(t, env.stats(t).DeltaUnavailable)
			assert.True(t, hasLine(env.logs, "INFO", "BEFORE INSERT OR UPDATE row trigger"))
			assert.Zero(t, env.stats(t).DeltaPasses)
		})
	}
}

func TestStore_Get_TriggerLostAndBack(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.srv.SetStamping("", table, pgfake.StampReplicaTrigger)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified, "not asked again before the interval")
	assert.Len(t, env.srv.Probes(), 1)

	env.env.advance(backstop)
	env.put(flagA, `{"v":"2"}`, baseMs+minute)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes), "every pass reads the whole table now")
	assert.True(t, env.stats(t).DeltaUnavailable)
	assert.Equal(t, 1, countLines(env.logs, "WARN", "BEFORE INSERT OR UPDATE row trigger"), "one line, at WARN")

	env.put(flagA, `{"v":"3"}`, baseMs+2*minute)

	got, err = env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"3"}}`, string(got.Bytes))
	assert.Equal(t, 1, countLines(env.logs, "WARN", "BEFORE INSERT OR UPDATE row trigger"), "not at each pass")

	env.srv.SetStamping("", table, pgfake.StampTrigger)
	env.env.advance(backstop)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.True(t, hasLine(env.logs, "INFO", "reads only the rows changed"))

	env.put(flagA, `{"v":"4"}`, baseMs+3*minute)

	got, err = env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"4"}}`, string(got.Bytes))
	assert.Equal(t, 2, env.stats(t).DeltaPasses, "the delta of the first pass and the one after: back")
	assert.False(t, env.stats(t).DeltaUnavailable)
}

func TestStore_Get_HotStandbyReadsInFull(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.srv.SetStandby(true)
	env.put(flagA, `{"v":"1"}`, baseMs)

	for range 3 {
		_, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: fileKey, Limit: limit})
		require.NoError(t, err)
	}

	assert.Equal(t, 1, countLines(env.logs, "INFO", "hot standby"), "one line for the state")
	assert.True(t, env.stats(t).DeltaUnavailable)
	assert.Zero(t, env.stats(t).DeltaPasses)

	for _, statement := range env.srv.Statements() {
		assert.NotContains(t, statement, "updated_at", "the plain statement of before")
	}

	env.srv.SetStandby(false)
	env.env.advance(backstop)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	got, err := env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Empty(t, got.Bytes)
	assert.Equal(t, 1, env.stats(t).DeltaPasses, "promoted: deltas again")
}

func TestStore_Get_UpdatesThatKeepTheirStampAreFound(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	farClock(env)
	env.put("x", `{"v":"1"}`, baseMs)
	env.put("y", `{}`, baseMs+10*minute)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	// a writer that changes the row and keeps its update time: no delta can see it
	env.put("x", `{"v":"2"}`, baseMs)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	env.env.advance(backstop)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{}}`, string(got.Bytes), "the full read serves it")
	assert.Equal(t, 1, countLines(env.logs, "WARN", "did not change with its content"), "one line")
	assert.NotContains(t, env.logs.String(), `"v":"2"`, "no row content in the log")
	assert.True(t, env.stats(t).DeltaUnavailable)

	// from now on every pass reads in full, and the next such write is served at once
	env.put("x", `{"v":"3"}`, baseMs)

	got, err = env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"3"},"y":{}}`, string(got.Bytes))
	assert.Equal(t, 1, countLines(env.logs, "WARN", "did not change with its content"), "not at each pass")

	// a quiet interval and a catalog check that passes: the deltas come back
	env.env.advance(backstop)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.True(t, hasLine(env.logs, "INFO", "update times are kept current again"))

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 2, env.stats(t).DeltaPasses, "the delta before it was found, and the one after")
	assert.False(t, env.stats(t).DeltaUnavailable)
}

func TestStore_Get_CountAgreesWithUnreadableRows(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put("a", `{"v":"1"}`, baseMs)
	env.put("b", `[1]`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)
	assert.False(t, env.stats(t).Unreconciled, "an unreadable row is counted as the set counts it")
	assert.Zero(t, env.stats(t).CountOffset)
	assert.False(t, hasLine(env.logs, "WARN", "count of rows"), "no misleading line")

	env.put("a", `{"v":"2"}`, baseMs+minute)

	_, err = env.get(t.Context())
	require.NoError(t, err)

	env.put("b", `{"v":"1"}`, baseMs+2*minute)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"},"b":{"v":"1"}}`, string(got.Bytes), "the repaired row")
	assert.Zero(t, env.stats(t).CountMismatches, "no full read for the repair")
	assert.Equal(t, 2, env.stats(t).DeltaPasses)
}

func TestStore_Get_RowAtTheBoundIsRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		stamp int64
	}{
		{name: "exactly at the mark less the overlap", stamp: baseMs + 8*minute},
		{name: "inside the overlap", stamp: baseMs + 9*minute},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			env := newRig(t, pgfake.StampTrigger)
			farClock(env)
			env.put("x", `{"v":"1"}`, baseMs)
			env.put("y", `{}`, baseMs+10*minute)

			_, err := env.get(t.Context())
			require.NoError(t, err)

			env.put("x", `{"v":"2"}`, tcase.stamp)

			got, err := env.get(t.Context())
			require.NoError(t, err)
			assert.JSONEq(t, `{"x":{"v":"2"},"y":{}}`, string(got.Bytes))
			assert.Equal(t, 1, env.stats(t).DeltaPasses)
			assert.Equal(t, 1, env.stats(t).FullPasses, "found by the delta, not by a full read")
		})
	}
}

func TestStore_Get_MissingTableCostsOneStatementAPass(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	store := storeOn(t, srv.URI(reader, readerPW), nil)

	for range 3 {
		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: limit})
		require.ErrorIs(t, err, objectstore.ErrNotFound)
	}

	assert.Len(t, srv.Statements(), 3, "the plain statement, as before")
	assert.Len(t, srv.Probes(), 1, "the catalog is asked once, not at every pass")
}

func TestStore_Get_RowsWithoutUpdateTime(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)
	env.srv.Upsert("", table, pgfake.JSON("b", `{}`).InFlagset("one"))

	for range 2 {
		_, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: fileKey, Limit: limit})
		require.NoError(t, err)
	}

	assert.Equal(t, 1, countLines(env.logs, "WARN", "without an update time"))
	assert.Equal(t, 2, env.stats(t).FullPasses, "every pass reads in full while a row has no update time")
}

func TestStore_Get_OptInLogsNoNews(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampNone)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.srv.SetStamping("", table, pgfake.StampTrigger)
	env.env.advance(backstop)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.NotContains(t, env.logs.String(), "any more", "the rows have an update time now: no news")
	assert.Equal(t, 2, strings.Count(env.logs.String(), "\n"), "the two lines of the two states")
}

// Two writes in one millisecond, one pass between them, are legitimate: the second is inside the overlap of the pass.
func TestStore_Get_TwoWritesInOneMillisecondDoNotDemote(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	farClock(env)

	stamp := baseMs + 30*minute
	env.put("x", `{"v":"1"}`, stamp)
	env.put("y", `{}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.put("x", `{"v":"2"}`, stamp)

	env.env.advance(backstop)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{}}`, string(got.Bytes), "the full read serves it")
	assert.False(t, hasLine(env.logs, "WARN", "did not change with its content"))
	assert.False(t, env.stats(t).DeltaUnavailable)
}

// A probe that fails at the backstop does not fail the pass: the held answer stands, the catalog is asked again at the
// next interval, and a probe that answers "not ready" still demotes.
func TestStore_Get_ProbeErrorAtTheBackstopKeepsTheCapability(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)
	require.Len(t, env.srv.Probes(), 1)

	env.srv.InjectProbe(pgfake.FaultShutdown)
	env.env.advance(backstop)
	env.put(flagA, `{"v":"2"}`, baseMs+minute)

	got, err := env.get(t.Context())
	require.NoError(t, err, "the pass serves")
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes))
	assert.Len(t, env.srv.Probes(), 2, "the probe ran and failed")
	assert.NotContains(t, env.logs.String(), `"level":"WARN"`)
	assert.False(t, env.stats(t).DeltaUnavailable)

	env.srv.InjectProbe(pgfake.FaultNone)
	env.env.advance(backstop - time.Millisecond)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Len(t, env.srv.Probes(), 2, "not asked again before the next interval")

	env.srv.SetStamping("", table, pgfake.StampReplicaTrigger)
	env.env.advance(time.Millisecond)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Len(t, env.srv.Probes(), 3, "asked at the next interval")
	assert.Equal(t, 1, countLines(env.logs, "WARN", "BEFORE INSERT OR UPDATE row trigger"), "an answer demotes")
	assert.True(t, env.stats(t).DeltaUnavailable)
}

// Two flag sets of one table ask the catalog at once. The probe that started first answers last, and its answer is
// older than the one held: it must not replace it, and a change it saw (a trigger that is gone by then) is no news.
func TestStore_Get_ProbeThatStartedEarlierDoesNotReplaceANewerAnswer(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)
	env.srv.Upsert("", table, pgfake.JSON(flagA, `{"v":"other"}`).InFlagset("other").At(baseMs))

	entered := make(chan struct{})
	release := make(chan struct{})

	// the first probe is held, before the server answers it; every other statement passes
	env.srv.Hold(func(ctx context.Context) error {
		if len(env.srv.Probes()) != 1 {
			return nil
		}

		close(entered)

		select {
		case <-release:
		case <-ctx.Done():
		}

		return nil
	})

	slow := make(chan error, 1)

	go func() {
		_, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: fileKey, Limit: limit})
		slow <- err
	}()

	<-entered
	env.env.advance(time.Minute)

	other, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: otherKey, Limit: limit})
	require.NoError(t, err)

	// the trigger is gone when the held probe is answered
	env.srv.SetStamping("", table, pgfake.StampReplicaTrigger)
	close(release)
	require.NoError(t, <-slow)

	require.Len(t, env.srv.Probes(), 2)
	assert.Zero(t, countLines(env.logs, "WARN", "BEFORE INSERT OR UPDATE row trigger"), "the older answer is not kept")

	env.srv.Upsert("", table, pgfake.JSON(flagA, `{"v":"changed"}`).InFlagset("other").At(baseMs+10*minute))

	got, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: otherKey, ETag: other.ETag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"changed"}}`, string(got.Bytes))
	assert.Len(t, env.srv.Probes(), 2, "the held answer stands: the catalog is not asked again")

	for _, one := range env.store.Stats() {
		if one.Key == "flags/other" {
			assert.Equal(t, 1, one.Stats.DeltaPasses, "the read after the old answer is a delta")
		}
	}
}
