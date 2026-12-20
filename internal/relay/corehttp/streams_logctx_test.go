package corehttp_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// The streams log through the logger of the context they were built with, with the attributes that logger carries; a
// context without a logger gives the default logger and does not panic.
func TestNewStreamsWith_LogsThroughTheContextOfTheConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		withLogger bool
	}{
		{name: "the context carries a logger", withLogger: true},
		{name: "the context carries no logger"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			cfg := &corehttp.StreamsConfig{
				Websocket: &panicWSBroker{state: &panicStreamState{panicOnWSAnon: true}},
				Label:     tt.name,
			}

			if tt.withLogger {
				cfg.Labels = logctx.With(t.Context(), logger.With(slog.String("probe", "streams")))
			}

			streams := corehttp.NewStreamsWith(cfg)

			t.Cleanup(func() { closeStreams(t, streams) })

			// the broker panics: the line of the recovered panic is the one that is logged
			streams.Revalidate(
				t.Context(),
				&flagruntime.Runtime{ByKey: map[string]*flagruntime.FlagSet{"k": {Name: "a"}}},
			)

			if !tt.withLogger {
				assert.Zero(t, logs.Len())

				return
			}

			require.NotZero(t, logs.Len())

			for _, entry := range logs.All() {
				assert.Equal(t, "streams", entry.ContextMap()["probe"], entry.Message)
			}
		})
	}
}
