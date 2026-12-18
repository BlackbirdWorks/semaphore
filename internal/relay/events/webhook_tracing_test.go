//go:build !docker

package events_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// The kinds whose URL path is a secret send their requests through the instrumented transport in its host-only mode:
// each call has a client span, and neither the path nor the query of the URL is in any span.
func TestWebhookKinds_ClientSpanIsHostOnly(t *testing.T) {
	t.Parallel()

	sendExport := func(ctx context.Context, t *testing.T, builder events.Builder, body, hookURL string) error {
		t.Helper()

		cfg, opts := parseDoc(t, connections+body, map[string]string{"URL": hookURL})
		builder.Secrets = opts

		built, err := builder.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)
		require.Len(t, built, 1)

		return built[0].Config.Exporter.Export(
			logctx.With(ctx, slog.New(slog.DiscardHandler)), []exporter.ExportableEvent{ev(1)})
	}

	sendNotify := func(ctx context.Context, t *testing.T, builder events.Builder, body, hookURL string) error {
		t.Helper()

		cfg, opts := parseDoc(t, connections+body, map[string]string{"URL": hookURL})
		builder.Secrets = opts

		built, err := builder.Notifiers(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)
		require.Len(t, built, 1)

		diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"f": &flagdef.InternalFlag{}}}

		return built[0].Notifier.Reveal().Notify(ctx, diff)
	}

	tests := []struct {
		send func(context.Context, *testing.T, events.Builder, string, string) error
		name string
		body string
	}{
		{
			name: "the webhook exporter",
			send: sendExport,
			body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}}\n",
		},
		{
			name: "the slack notifier",
			send: sendNotify,
			body: "notifiers:\n  n: {kind: slack, webhookUrl: {fromEnv: URL}}\n",
		},
		{
			name: "the discord notifier",
			send: sendNotify,
			body: "notifiers:\n  n: {kind: discord, webhookUrl: {fromEnv: URL}}\n",
		},
		{
			name: "the webhook notifier",
			send: sendNotify,
			body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			headers := make(chan http.Header, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				headers <- r.Header.Clone()

				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			providers, sink := tracedProviders(t)
			builder := events.Builder{Factory: connection.New(connection.WithTracing(providers))}

			// a sampled span and a baggage member on the context: none of it may reach the receiver
			member, err := baggage.NewMember("tenant", "acme")
			require.NoError(t, err)

			bag, err := baggage.New(member)
			require.NoError(t, err)

			ctx, span := providers.Tracer().Start(
				baggage.ContextWithBaggage(t.Context(), bag),
				"request",
				trace.WithSpanKind(trace.SpanKindServer),
			)
			defer span.End()

			require.NoError(
				t,
				tt.send(ctx, t, builder, tt.body, server.URL+"/hooks/"+hookSecret()+"?key="+hookSecret()),
			)

			got := <-headers
			for _, name := range []string{"Traceparent", "Tracestate", "Baggage"} {
				assert.Empty(t, got.Values(name), "a third party gets no %s header", name)
			}

			var clients int

			for _, span := range sink.Ended() {
				if span.SpanKind() == trace.SpanKindClient {
					clients++
				}
			}

			assert.Positive(t, clients, "the call has a client span")
			assertNoSecretInSpans(t, sink, hookSecret())
		})
	}
}

func hookSecret() string {
	return testsecret.Decode("SE9PS1NFQ1JFVC10b2tlbg==")
}
