package relaycore_test

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

type ctxMarkKey struct{}

// The report of a round runs for as long as the core does: it uses the context of Run, not the context of the build,
// which ended when New returned.
func TestCore_RoundReportUsesTheContextOfRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)
		put("flags/a.yaml", flagsYAML(1))
		put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{})
		deps, harness := newBubbleDeps(t, opts)
		logs := slogutil.NewContextHandler()
		deps.Logger = slog.New(logs)

		cfg := parse(t, fileDocQuiet(dir, ""), opts)
		harness.lanes = 2

		buildCtx, endBuild := context.WithCancel(context.WithValue(t.Context(), ctxMarkKey{}, "build"))
		core, err := relaycore.New(buildCtx, cfg, deps)
		require.NoError(t, err)
		endBuild()

		built := len(logs.Contexts())

		runCtx, endRun := context.WithCancel(context.WithValue(t.Context(), ctxMarkKey{}, "run"))
		harness.cancel, harness.core = endRun, core

		go func() { harness.runDone <- core.Run(runCtx) }()

		t.Cleanup(func() {
			endRun()
			require.NoError(t, core.Shutdown(context.WithoutCancel(t.Context())))
		})

		harness.settle(t)

		seen := logs.Contexts()[built:]
		require.NotEmpty(t, seen)

		var run int

		for _, ctx := range seen {
			assert.NotEqual(t, "build", ctx.Value(ctxMarkKey{}), "nothing logs with the context of the build after New")

			if ctx.Value(ctxMarkKey{}) == "run" {
				run++
			}
		}

		assert.Positive(t, run, "the report of a round logs with the context of Run")
	})
}
