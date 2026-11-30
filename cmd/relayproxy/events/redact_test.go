package events_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	redactURL      = "https://hook.example/CANARY-URL-0001"
	redactSecret   = "CANARY-SECRET-0002"
	redactHeader   = "CANARY-HEADER-0003"
	redactPassword = "CANARY-KAFKA-PASSWORD-0004"
	redactUser     = "svc-user"
)

// buildDef builds the exporter of the document, whose secrets the environment gives.
func buildDef(tb testing.TB, doc string, env map[string]string) events.ExporterDef {
	tb.Helper()

	cfg, opts := parseDoc(tb, "version: 2\n"+doc, env)

	built, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(tb, err)
	require.Len(tb, built, 1)

	return built[0]
}

// ExporterDef.Redact hides every secret the builder resolved for the entry: the endpoint, the signing secret and the
// header values of a webhook, the password of a kafka exporter and the user and password pair that a client puts in a
// Basic header. An exporter without secrets returns the text unchanged.
func TestExporterDef_Redact(t *testing.T) {
	t.Parallel()

	const webhook = `exporters:
  e:
    kind: webhook
    endpointUrl: {fromEnv: URL}
    secret: {fromEnv: SECRET}
    headers: {X-Token: {fromEnv: TOKEN}}
`

	const kafka = `exporters:
  e:
    kind: kafka
    kafka:
      topic: t
      addresses: ["h:9092"]
      net: {sasl: {enable: true, mechanism: PLAIN, user: ` + redactUser + `, password: {fromEnv: PASS}}}
`

	const file = "exporters:\n  e: {kind: log}\n"

	env := map[string]string{
		"URL": redactURL, "SECRET": redactSecret, "TOKEN": redactHeader, "PASS": redactPassword,
	}

	basic := func(pair string) string {
		return "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte(pair))
	}

	tests := []struct {
		name string
		doc  string
		text string
		want string
	}{
		{
			name: "webhook endpoint", doc: webhook, text: "post " + redactURL + " failed",
			want: "post [REDACTED] failed",
		},
		{
			name: "webhook signing secret", doc: webhook, text: "key " + redactSecret + " rejected",
			want: "key [REDACTED] rejected",
		},
		{
			name: "webhook header value", doc: webhook, text: "X-Token: " + redactHeader, want: "X-Token: [REDACTED]",
		},
		{
			name: "webhook secrets in one text", doc: webhook,
			text: redactURL + " " + redactSecret + " " + redactHeader, want: "[REDACTED] [REDACTED] [REDACTED]",
		},
		{name: "kafka password", doc: kafka, text: "sasl " + redactPassword, want: "sasl [REDACTED]"},
		{
			name: "kafka user and password pair in a Basic header", doc: kafka,
			text: basic(redactUser + ":" + redactPassword), want: "Authorization: Basic [REDACTED]",
		},
		{
			name: "kafka user alone is not a secret",
			doc:  kafka,
			text: "user " + redactUser,
			want: "user " + redactUser,
		},
		{name: "a text without a secret", doc: webhook, text: "connection refused", want: "connection refused"},
		{
			name: "an exporter without secrets",
			doc:  file,
			text: redactSecret + " " + redactURL,
			want: redactSecret + " " + redactURL,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def := buildDef(t, tt.doc, env)

			assert.Equal(t, tt.want, def.Redact(tt.text))
		})
	}
}

// An error that a failing exporter returns is scrubbed before the engine manager logs it: no record of the logger has
// the secret, and the records say where it was.
func TestDispatcher_FailingExporterIsScrubbedInTheLog(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	sink := echoExporter{err: fmt.Errorf("post %s: %w", redactURL, errRemote)}

	newManager, tap := tapped()
	disp := newDispatcher(t, &events.DispatcherConfig{NewManager: newManager, Logger: logger})
	require.NoError(t, disp.Start(context.Background()))

	_, err := disp.Apply(context.Background(), []events.ExporterDef{
		events.NewExporterDef("a", "webhook", "v1", sink,
			exporter.Config{FlushInterval: time.Hour, MaxEventInMemory: 1}, redactURL),
	})
	require.NoError(t, err)

	require.True(t, disp.Collect(ev(0)))
	await(t, tap, "the event to reach the manager")

	_, err = disp.Shutdown(bounded(t))
	require.NoError(t, err)

	var all strings.Builder

	for _, entry := range logs.All() {
		all.WriteString(entry.Message)

		for _, attr := range entry.Attrs {
			all.WriteString(" " + attr.Key + "=" + attr.Value.String())
		}

		all.WriteString("\n")
	}

	assert.NotContains(t, all.String(), "CANARY-URL")
	assert.Contains(t, all.String(), "post [REDACTED]: remote refused")
}
