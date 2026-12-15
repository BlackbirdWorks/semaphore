package events_test

import (
	"fmt"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// The failure line of a usage exporter names the class of what went wrong (refused, dns), not "other": the class
// survives the engine, which keeps the text of the failure fixed.
const (
	kindRedis   = "redis"
	kindValkey  = "valkey"
	wantRefused = "refused"
	userRelay   = "relay"
)

func TestUsageExporterFailureLineNamesTheClass(t *testing.T) {
	t.Parallel()

	closed, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	refused := closed.Addr().String()

	require.NoError(t, closed.Close())

	tests := []struct {
		name    string
		kind    string
		address string
		want    string
	}{
		{name: "valkey refused", kind: kindValkey, address: refused, want: wantRefused},
		{name: "valkey dns", kind: kindValkey, address: "no-such-host.invalid:6379", want: "dns"},
		{name: "redis refused", kind: kindRedis, address: refused, want: wantRefused},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, fmt.Sprintf(`version: 2
connections:
  store: {type: %s, addresses: ["%s"], timeouts: {connect: 1s}}
exporters:
  usage-out: {kind: %s, connection: store, eventType: usage, retry: {maxAttempts: 1}}
`, tt.kind, tt.address, tt.kind), nil)

			used := time.Date(2099, time.December, 1, 12, 0, 0, 0, time.UTC)
			defs, buildErr := events.Builder{Secrets: opts, Now: func() time.Time { return used }}.Exporters(
				t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, buildErr)
			require.Len(t, defs, 1)

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			ctx := logctx.With(t.Context(), logger)

			require.Error(t, defs[0].Config.Exporter.Export(ctx,
				[]exporter.ExportableEvent{exporter.NewUsageEvent("s", "the-flag", 3, used, used, used)}))

			lines := logs.FilterMessageSnippet("kept for the next flush").All()
			require.Len(t, lines, 1)
			assert.Equal(t, tt.want, lines[0].ContextMap()["connectionError"])
		})
	}
}
