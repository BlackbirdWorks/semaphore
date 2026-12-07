package valkeyexporter_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

const (
	denySet = "NOPERM User u has no permissions to run the 'set' command"
	denyGet = "NOPERM User u has no permissions to run the 'get' command"
)

func setCommands(fake *valkeyfake.Store) int {
	count := 0

	for _, cmd := range fake.Commands() {
		if strings.HasPrefix(cmd, "SET ") {
			count++
		}
	}

	return count
}

// TestExporter_Export_MarkerSetRefused: a user that may not run SET (the permissions of the guide before the markers)
// loses nothing: the flush sends the set again without the marker, the exporter runs without markers and says so once
// (WARN), asks again after ten minutes, and writes markers again when the server accepts them (one INFO).
func TestExporter_Export_MarkerSetRefused(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, clk := rig.exp, rig.fake, rig.clk
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)

	fake.Deny(denySet, "SET")

	export := func(count int64) {
		t.Helper()

		require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", count, used)}))
	}

	export(3)
	assert.EqualValues(t, 3, held(fake, "s"), "the set was sent again without the marker, once")
	assert.Zero(t, exp.Dropped())
	assert.True(t, exp.MarkerRefused())
	assert.Empty(t, markers(fake))

	// the permission is back, but the exporter asks again only after ten minutes
	fake.Allow("SET")
	clk.advance(9 * time.Minute)
	export(4)
	assert.EqualValues(t, 7, held(fake, "s"))
	assert.Zero(t, setCommands(fake), "no marker before the interval has passed")
	assert.True(t, exp.MarkerRefused())

	clk.advance(2 * time.Minute)
	export(5)
	assert.EqualValues(t, 12, held(fake, "s"))
	assert.Equal(t, 1, setCommands(fake), "the marker is tried again")
	assert.False(t, exp.MarkerRefused())
	assert.Len(t, markers(fake), 1)

	assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "one WARN")
	assert.Equal(t, 1, logs.FilterMessageSnippet("writes its delivery markers again").Len(), "one INFO")
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_MarkerSetRefusedAgain: the ask after the interval is refused again: the counts still arrive once,
// the state does not change and nothing more is logged; the next ask is ten minutes after that one.
func TestExporter_Export_MarkerSetRefusedAgain(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, clk := rig.exp, rig.fake, rig.clk
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)

	fake.Deny(denySet, "SET")

	for flush := range 3 {
		require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 2, used)}), "flush %d", flush)
		clk.advance(11 * time.Minute)
	}

	assert.EqualValues(t, 6, held(fake, "s"))
	assert.True(t, exp.MarkerRefused())
	assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "one WARN")
	assert.Zero(t, logs.FilterMessageSnippet("writes its delivery markers again").Len())
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_MarkerGetRefused: a user that may write markers but not read them cannot know the outcome of a
// lost answer: the set is sent again as it was before the markers (the count can arrive twice), nothing is dropped,
// and the exporter runs without markers from then on.
func TestExporter_Export_MarkerGetRefused(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake := rig.exp, rig.fake
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)

	fake.Deny(denyGet, "GET")
	fake.InjectLostExec(true, 0)

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 5, used)}))
	assert.EqualValues(t, 10, held(fake, "s"), "applied, lost, and repeated: at least once")
	assert.Zero(t, exp.Dropped())
	assert.True(t, exp.MarkerRefused())
	assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len())

	// without markers a lost answer is repeated blind, as before the markers
	fake.InjectLostExec(true, 0)

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 1, used)}))
	assert.EqualValues(t, 12, held(fake, "s"))
	assert.Equal(t, 1, setCommands(fake), "no marker after the refusal")
}

// TestExporter_Export_MarkerSetRefusedAtExec: a server that checks the permission when EXEC runs a command refuses the
// marker SET inside the EXEC answer, after the other commands were applied. The set is counted once and never sent
// again, nothing is dropped and no "drops counts" line is logged; the exporter runs without markers and says so once,
// and a later lost answer is repeated without a marker, as for any refused marker.
func TestExporter_Export_MarkerSetRefusedAtExec(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake := rig.exp, rig.fake
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)

	fake.DenyAtExec(denySet, "SET")

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 3, used)}))
	assert.EqualValues(t, 3, held(fake, "s"), "applied once, not sent again")
	assert.Zero(t, exp.Dropped())
	assert.True(t, exp.MarkerRefused())
	assert.Empty(t, markers(fake))
	assert.Zero(t, logs.FilterMessageSnippet("drops counts").Len(), "no count was lost")
	assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "one WARN")

	// the next flush runs without a marker and logs nothing more
	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 2, used)}))
	assert.EqualValues(t, 5, held(fake, "s"))
	assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "still one WARN")
	assert.Zero(t, logs.FilterMessageSnippet("writes its delivery markers again").Len())
}

// TestExporter_Export_MarkerSetRefusedAtExecWithLostAnswer: the known limit. A user whose marker SET is refused only
// when EXEC runs, with the EXEC answer lost, applied the counts and left no marker: the read finds none and the set
// is sent again, so the count arrives twice (at least once). The exporter then runs without markers.
func TestExporter_Export_MarkerSetRefusedAtExecWithLostAnswer(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake := rig.exp, rig.fake
	used := now().Add(-time.Minute)

	fake.DenyAtExec(denySet, "SET")
	fake.InjectLostExec(true, 0)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))
	assert.EqualValues(t, 10, held(fake, "s"), "applied, lost, and sent again: the documented limit")
	assert.Empty(t, markers(fake))
	assert.True(t, exp.MarkerRefused())
	assert.Zero(t, exp.Dropped())
}
