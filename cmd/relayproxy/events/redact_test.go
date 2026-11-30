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

// An error that a failing exporter returns is scrubbed before the engine manager logs it: no record of the logger has
// a secret of the definition, in the forms it can take (raw, in a Basic header as a user and password pair), and the
// records say where it was. A text without a secret and an exporter without secrets are logged as they are.
func TestDispatcher_FailingExporterIsScrubbedInTheLog(t *testing.T) {
	t.Parallel()

	basic := func(pair string) string {
		return "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte(pair))
	}

	tests := []struct {
		name    string
		text    string
		want    string
		secrets []string
	}{
		{
			name: "webhook endpoint", secrets: []string{redactURL}, text: "post " + redactURL + ": remote refused",
			want: "post [REDACTED]: remote refused",
		},
		{
			name:    "signing secret",
			secrets: []string{redactURL, redactSecret},
			text:    "key " + redactSecret + " rejected",
			want:    "key [REDACTED] rejected",
		},
		{
			name: "header value", secrets: []string{redactHeader}, text: "X-Token: " + redactHeader,
			want: "X-Token: [REDACTED]",
		},
		{
			name: "secrets in one text", secrets: []string{redactURL, redactSecret, redactHeader},
			text: redactURL + " " + redactSecret + " " + redactHeader, want: "[REDACTED] [REDACTED] [REDACTED]",
		},
		{
			name: "kafka password", secrets: []string{redactPassword}, text: "sasl " + redactPassword,
			want: "sasl [REDACTED]",
		},
		{
			name:    "user and password pair in a Basic header",
			secrets: []string{redactPassword, redactUser + ":" + redactPassword},
			text:    basic(redactUser + ":" + redactPassword), want: "Authorization: Basic [REDACTED]",
		},
		{
			name: "a user alone is not a secret", secrets: []string{redactPassword}, text: "user " + redactUser,
			want: "user " + redactUser,
		},
		{
			name: "a text without a secret", secrets: []string{redactURL}, text: "connection refused",
			want: "connection refused",
		},
		{
			name: "an exporter without secrets", text: redactSecret + " " + redactURL,
			want: redactSecret + " " + redactURL,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			sink := echoExporter{err: fmt.Errorf("%s: %w", tt.text, errRemote)}

			newManager, tap := tapped()
			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: newManager, Logger: logger})
			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(context.Background(), []events.ExporterDef{
				events.NewExporterDef("a", "webhook", "v1", sink, nil,
					exporter.Config{FlushInterval: time.Hour, MaxEventInMemory: 1}, tt.secrets...),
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

			assert.Contains(t, all.String(), tt.want+": remote refused")

			if tt.want != tt.text {
				assert.NotContains(t, all.String(), "CANARY")
			}
		})
	}
}
