package valkeyexporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const denyPersist = "NOPERM User u has no permissions to run the 'persist' command"

const denyHincrby = "NOPERM User u has no permissions to run the 'hincrby' command"

// TestExporter_Export_RefusedCommandWithoutCounts: a command that carries no count (here the one that keeps the
// last-used key) refused by permission when EXEC runs it drops nothing: the counts are applied, none is dropped, and
// the line says which command was refused, the verb only, and never claims that counts were dropped.
func TestExporter_Export_RefusedCommandWithoutCounts(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-1)

	fake.DenyAtExec(denyPersist, "PERSIST")

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 4, used)}))

	assert.EqualValues(t, 4, held(fake, "s"), "the counts were applied")
	assert.Zero(t, exp.Dropped(), "nothing was dropped")
	assert.Zero(t, logs.FilterMessageSnippet("drops counts").Len(), "no line claims a drop")

	refused := logs.FilterMessageSnippet("refuses for good").All()
	require.Len(t, refused, 1)
	assert.Equal(t, "PERSIST", refused[0].ContextMap()["command"])
	assert.Equal(t, "NOPERM", refused[0].ContextMap()["code"])
	assert.NotContains(t, refused[0].ContextMap(), "counts")
}

// TestExporter_Export_RefusalGainsCounts: a refusal of a command without counts, then a refusal of a command that
// carries counts with the same code, logs the drop line once: the state changed from no loss to a loss. A third
// identical refusal is quiet.
func TestExporter_Export_RefusalGainsCounts(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-1)

	fake.DenyAtExec(denyPersist, "PERSIST")
	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 4, used)}))
	assert.Equal(t, 1, logs.FilterMessageSnippet("refuses for good").Len())
	assert.Zero(t, logs.FilterMessageSnippet("drops counts").Len())

	fake.DenyAtExec(denyHincrby, "HINCRBY")
	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "b", 3, used)}))
	require.Positive(t, exp.Dropped(), "counts were dropped")
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len(), "the loss is logged when it starts")

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "c", 2, used)}))
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len(), "the same state stays quiet")
}

// TestExporter_Export_RecoveryLineMatchesWhatHappened: after a refusal that lost no count the line says the command
// is accepted again, and never that the exporter "drops no counts again" (nothing was dropped); after a refusal that
// lost counts the line says that the loss ended.
func TestExporter_Export_RecoveryLineMatchesWhatHappened(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		deny        string
		command     string
		wantAccepts int
		wantNoDrops int
	}{
		{name: "no count was lost", deny: denyPersist, command: "PERSIST", wantAccepts: 1, wantNoDrops: 0},
		{name: "counts were lost", deny: denyHincrby, command: "HINCRBY", wantAccepts: 0, wantNoDrops: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := hourOnly(store)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-1)

			fake.DenyAtExec(tt.deny, tt.command)
			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 4, used)}))
			assert.Equal(t, 1, logs.FilterMessageSnippet("refuses for good").Len(), "logged when it starts")

			fake.Allow(tt.command)
			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 4, used)}))

			assert.Equal(t, tt.wantAccepts, logs.FilterMessageSnippet("accepts the command").Len())
			assert.Equal(t, tt.wantNoDrops, logs.FilterMessageSnippet("drops no counts again").Len())
		})
	}
}
