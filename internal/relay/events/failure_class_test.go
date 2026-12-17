package events_test

import (
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// The failure line of a usage exporter names the class of what went wrong (refused, dns), not "other": the class
// survives the engine, which keeps the text of the failure fixed.
const (
	kindRedis   = "redis"
	kindValkey  = "valkey"
	wantRefused = "refused"
	wantTimeout = "timeout"
	userRelay   = "relay"
)

func TestUsageExporterFailureLineNamesTheClass(t *testing.T) {
	t.Parallel()

	refused := testhelpers.RefusedAddr(t)

	// a server that takes the connection and never answers: the kernel completes the handshake, nothing reads
	silent, _ := testhelpers.ListenLocal(t)
	stalled := silent.Addr().String()

	// the connect timeout and the timeout of a read of the server that takes the connection and stays silent
	timeouts := map[string]string{kindRedis: "connect: 1s, read: 1s, write: 1s", kindValkey: "connect: 1s, io: 1s"}

	tests := []struct {
		name    string
		kind    string
		address string
		want    string
	}{
		{name: "valkey refused", kind: kindValkey, address: refused, want: wantRefused},
		{name: "valkey dns", kind: kindValkey, address: "no-such-host.invalid:6379", want: "dns"},
		{name: "redis refused", kind: kindRedis, address: refused, want: wantRefused},
		{name: "valkey timeout", kind: kindValkey, address: stalled, want: wantTimeout},
		{name: "redis timeout", kind: kindRedis, address: stalled, want: wantTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, fmt.Sprintf(`version: 2
connections:
  store: {type: %s, addresses: ["%s"], timeouts: {%s}}
exporters:
  usage-out: {kind: %s, connection: store, eventType: usage, retry: {maxAttempts: 1}}
`, tt.kind, tt.address, timeouts[tt.kind], tt.kind), nil)

			used := time.Date(2099, time.December, 1, 12, 0, 0, 0, time.UTC)
			defs, buildErr := events.Builder{Secrets: opts, Now: func() time.Time { return used }}.Exporters(
				t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, buildErr)
			require.Len(t, defs, 1)

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			ctx := logctx.With(t.Context(), logger)

			require.Error(t, defs[0].Config.Exporter.Export(ctx,
				[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
					FlagSet:     "s",
					Key:         usageTheFlag,
					Count:       3,
					LastUsed:    used,
					WindowStart: used,
					WindowEnd:   used,
				})}))

			lines := logs.FilterMessageSnippet("kept for the next flush").All()
			require.Len(t, lines, 1)
			assert.Equal(t, tt.want, lines[0].ContextMap()["connectionError"])
		})
	}
}
