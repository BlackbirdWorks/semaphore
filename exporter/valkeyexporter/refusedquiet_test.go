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

// TestExporter_Export_RefusedCommandWithoutCounts: a command that carries no count (here the one that keeps the
// last-used key) refused by permission when EXEC runs it drops nothing: the counts are applied, none is dropped, and
// the line says which command was refused, the verb only, and never claims that counts were dropped.
func TestExporter_Export_RefusedCommandWithoutCounts(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := hourOnly(store)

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
