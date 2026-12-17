package relaycore_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
)

type ctxMarkKey struct{}

// ctxSeen is a log handler that keeps the context that each record was logged with.
type ctxSeen struct {
	mu   *sync.Mutex
	seen map[string][]context.Context
}

func (ctxSeen) Enabled(context.Context, slog.Level) bool { return true }

func (h ctxSeen) Handle(ctx context.Context, rec slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.seen[rec.Message] = append(h.seen[rec.Message], ctx)

	return nil
}

func (h ctxSeen) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h ctxSeen) WithGroup(string) slog.Handler { return h }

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
		logs := ctxSeen{mu: &sync.Mutex{}, seen: map[string][]context.Context{}}
		deps.Logger = slog.New(logs)

		cfg := parse(t, fileDocQuiet(dir, ""), opts)
		harness.lanes = 2

		buildCtx, endBuild := context.WithCancel(context.WithValue(t.Context(), ctxMarkKey{}, "build"))
		core, err := relaycore.New(buildCtx, cfg, deps)
		require.NoError(t, err)
		endBuild()

		runCtx, endRun := context.WithCancel(context.WithValue(t.Context(), ctxMarkKey{}, "run"))
		harness.cancel, harness.core = endRun, core

		go func() { harness.runDone <- core.Run(runCtx) }()

		t.Cleanup(func() {
			endRun()
			require.NoError(t, core.Shutdown(context.WithoutCancel(t.Context())))
		})

		harness.settle(t)

		logs.mu.Lock()
		defer logs.mu.Unlock()

		told := logs.seen[readyMsg]
		require.NotEmpty(t, told, "the flag set was told as ready")

		for _, ctx := range told {
			require.NoError(t, ctx.Err())
			assert.Equal(t, "run", ctx.Value(ctxMarkKey{}))
		}
	})
}
