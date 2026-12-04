//go:build !docker

package events_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const hookSecret = "HOOKSECRET-token"

// The kinds whose URL path is a secret send their requests through the instrumented transport in its host-only mode:
// each call has a client span, and neither the path nor the query of the URL is in any span.
func TestWebhookKinds_ClientSpanIsHostOnly(t *testing.T) {
	t.Parallel()

	sendExport := func(t *testing.T, builder events.Builder, body, hookURL string) error {
		t.Helper()

		cfg, opts := parseDoc(t, connections+body, map[string]string{"URL": hookURL})
		builder.Secrets = opts

		built, err := builder.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)
		require.Len(t, built, 1)

		return built[0].Config.Exporter.Export(
			logctx.With(t.Context(), slog.New(slog.DiscardHandler)), []exporter.ExportableEvent{ev(1)})
	}

	sendNotify := func(t *testing.T, builder events.Builder, body, hookURL string) error {
		t.Helper()

		cfg, opts := parseDoc(t, connections+body, map[string]string{"URL": hookURL})
		builder.Secrets = opts

		built, err := builder.Notifiers(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)
		require.Len(t, built, 1)

		diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"f": &flagdef.InternalFlag{}}}

		return built[0].Notifier.Unseal().Notify(t.Context(), diff)
	}

	tests := []struct {
		send func(*testing.T, events.Builder, string, string) error
		name string
		body string
	}{
		{name: "the webhook exporter", send: sendExport, body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}}\n"},
		{name: "the slack notifier", send: sendNotify, body: "notifiers:\n  n: {kind: slack, webhookUrl: {fromEnv: URL}}\n"},
		{name: "the discord notifier", send: sendNotify, body: "notifiers:\n  n: {kind: discord, webhookUrl: {fromEnv: URL}}\n"},
		{name: "the webhook notifier", send: sendNotify, body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			providers, sink := tracedProviders(t)
			builder := events.Builder{Factory: connection.New(connection.WithTracing(providers))}

			require.NoError(t, tt.send(t, builder, tt.body, server.URL+"/hooks/"+hookSecret+"?key="+hookSecret))

			var clients int

			for _, span := range sink.Ended() {
				if span.SpanKind() == trace.SpanKindClient {
					clients++
				}
			}

			assert.Positive(t, clients, "the call has a client span")
			assertNoSecretInSpans(t, sink, hookSecret)
		})
	}
}
