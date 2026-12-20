package events_test

import (
	"context"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	secretEight = "abcdefgh"
	redacted    = "[REDACTED]"
)

const (
	redactURL    = "https://hook.example/CANARY-URL-0001"
	redactHeader = "CANARY-HEADER-0003"
	redactUser   = "svc-user"
)

var errRemote = errors.New("remote refused")

// echoExporter fails with an error that carries the text it was built with, like an HTTP client that names the
// URL it called.
type echoExporter struct{ err error }

// jsonEscaped encodes a string as JSON, with or without the escaping of HTML characters, and returns it without its
// quotes.
func jsonEscaped(value string, escapeHTML bool) string {
	opts := jsonkit.Readable()
	if escapeHTML {
		opts = jsonkit.Wire()
	}

	out, err := jsonv2.Marshal(value, opts)
	if err != nil {
		return ""
	}

	return strings.TrimSuffix(string(out), `"`)[1:]
}

func (echoExporter) IsBulk() bool { return true }

func (e echoExporter) Export(context.Context, []exporter.ExportableEvent) error {
	return e.err
}

// The message of an error of an exporter hides a secret in each form it can take, and the cause stays reachable. A
// secret shorter than eight characters is not looked for, and of two secrets where one contains the other the longer
// is replaced whole.
func TestNewExporterDef(t *testing.T) {
	t.Parallel()

	const (
		token = "tok en/with+chars&<html>\"quoted\""
		short = "abc123"
		pair  = "svc-user:p4ss/word+7"
	)

	encoded := redacted + ": remote refused"
	b64 := func(enc *base64.Encoding, value string) string { return enc.EncodeToString([]byte(value)) }

	tests := []struct {
		err     error
		name    string
		want    string
		secrets []string
	}{
		{name: "raw", err: fmt.Errorf("post %s: %w", token, errRemote), want: "post [REDACTED]: remote refused"},
		{
			name: "query escaped", err: fmt.Errorf("post ?t=%s: %w", url.QueryEscape(token), errRemote),
			want: "post ?t=[REDACTED]: remote refused",
		},
		{
			name: "path escaped", err: fmt.Errorf("post /%s: %w", url.PathEscape(token), errRemote),
			want: "post /[REDACTED]: remote refused",
		},
		{
			name: "json escaped", err: fmt.Errorf(`body {"k":%q}: %w`, token, errRemote),
			want: `body {"k":"[REDACTED]"}: remote refused`,
		},
		{
			name: "json escaped without html escaping",
			err:  fmt.Errorf(`body {"k":"%s"}: %w`, jsonEscaped(token, false), errRemote),
			want: `body {"k":"[REDACTED]"}: remote refused`,
		},
		{
			name: "base64 standard padded", err: fmt.Errorf("h %s: %w", b64(base64.StdEncoding, token), errRemote),
			want: "h " + encoded,
		},
		{
			name: "base64 standard unpadded", err: fmt.Errorf("h %s: %w", b64(base64.RawStdEncoding, token), errRemote),
			want: "h " + encoded,
		},
		{
			name: "base64 url padded", err: fmt.Errorf("h %s: %w", b64(base64.URLEncoding, token), errRemote),
			want: "h " + encoded,
		},
		{
			name: "base64 url unpadded", err: fmt.Errorf("h %s: %w", b64(base64.RawURLEncoding, token), errRemote),
			want: "h " + encoded,
		},
		{
			name: "basic header of a user and password pair", secrets: []string{pair},
			err:  fmt.Errorf("Authorization: Basic %s: %w", b64(base64.StdEncoding, pair), errRemote),
			want: "Authorization: Basic [REDACTED]: remote refused",
		},
		{
			name: "two secrets in one message", secrets: []string{token, "second-secret-value"},
			err:  fmt.Errorf("a %s b second-secret-value: %w", token, errRemote),
			want: "a [REDACTED] b [REDACTED]: remote refused",
		},
		{name: "no secret in the message", err: errRemote, want: "remote refused"},
		{
			name: "a secret shorter than 8 characters is not looked for", secrets: []string{short},
			err: fmt.Errorf("post %s: %w", short, errRemote), want: "post abc123: remote refused",
		},
		{
			name:    "the longer of two secrets that overlap is replaced whole",
			secrets: []string{secretEight, "abcdefghi"},
			err: fmt.Errorf(
				"post abcdefghi and abcdefgh: %w",
				errRemote,
			),
			want: "post [REDACTED] and [REDACTED]: remote refused",
		},
		{
			name: "a secret of exactly 8 characters in base64", secrets: []string{secretEight},
			err:  fmt.Errorf("h %s: %w", b64(base64.StdEncoding, secretEight), errRemote),
			want: "h " + encoded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			secrets := tt.secrets
			if secrets == nil {
				secrets = []string{token}
			}

			def := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: echoExporter{err: tt.err},
				Closer:   nil,
				Config: exporter.Config{
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxEventInMemory: 0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
				Secrets: secrets,
			})

			err := def.Config.Exporter.Export(context.Background(), nil)
			require.Error(t, err)
			assert.Equal(t, "run the exporter: "+tt.want, err.Error())
			require.ErrorIs(t, err, errRemote, "the cause is still reachable")
		})
	}
}

// The wrapper of an exporter prints nothing, in any verb.
func TestNewExporterDef_PrintsNothing(t *testing.T) {
	t.Parallel()

	def := events.NewExporterDef(&events.ExporterDefParams{
		Name:     "a",
		Kind:     kindFile,
		Identity: "v1",
		Exporter: echoExporter{},
		Closer:   nil,
		Config: exporter.Config{
			Exporter:         nil,
			Now:              nil,
			FlushInterval:    0,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
		Secrets: []string{"a-secret-of-some-length"},
	})

	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		assert.Equal(t, redacted, fmt.Sprintf(format, def.Config.Exporter), format)
	}
}

// The holder of a sealed value prints nothing and gives the value back to the one that unseals it.
func TestSeal(t *testing.T) {
	t.Parallel()

	sealed := secret.Seal("a-secret-url")

	require.Equal(t, "a-secret-url", sealed.Reveal())
	assert.Equal(t, redacted, sealed.String())
	assert.Equal(t, redacted, sealed.GoString())
	assert.Equal(t, redacted, sealed.LogValue().String())
}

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
			secrets: []string{redactURL, redactSecret()},
			text:    "key " + redactSecret() + " rejected",
			want:    "key [REDACTED] rejected",
		},
		{
			name: "header value", secrets: []string{redactHeader}, text: "X-Token: " + redactHeader,
			want: "X-Token: [REDACTED]",
		},
		{
			name: "secrets in one text", secrets: []string{redactURL, redactSecret(), redactHeader},
			text: redactURL + " " + redactSecret() + " " + redactHeader, want: "[REDACTED] [REDACTED] [REDACTED]",
		},
		{
			name: "kafka password", secrets: []string{redactPassword()}, text: "sasl " + redactPassword(),
			want: "sasl [REDACTED]",
		},
		{
			name:    "user and password pair in a Basic header",
			secrets: []string{redactPassword(), redactUser + ":" + redactPassword()},
			text:    basic(redactUser + ":" + redactPassword()), want: "Authorization: Basic [REDACTED]",
		},
		{
			name: "a user alone is not a secret", secrets: []string{redactPassword()}, text: "user " + redactUser,
			want: "user " + redactUser,
		},
		{
			name: "a text without a secret", secrets: []string{redactURL}, text: "connection refused",
			want: "connection refused",
		},
		{
			name: "an exporter without secrets", text: redactSecret() + " " + redactURL,
			want: redactSecret() + " " + redactURL,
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
				events.NewExporterDef(&events.ExporterDefParams{
					Name:     "a",
					Kind:     "webhook",
					Identity: "v1",
					Exporter: sink,
					Closer:   nil,
					Config: exporter.Config{
						FlushInterval:    time.Hour,
						MaxEventInMemory: 1,
						Exporter:         nil,
						Now:              nil,
						MaxQueuedEvents:  0,
						MaxBytes:         0,
						MaxFlushBackoff:  0,
						RetryMaxElapsed:  0,
					},
					Secrets: tt.secrets,
				}),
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

func redactSecret() string {
	return testsecret.Decode("Q0FOQVJZLVNFQ1JFVC0wMDAy")
}

func redactPassword() string {
	return testsecret.Decode("Q0FOQVJZLUtBRktBLVBBU1NXT1JELTAwMDQ=")
}
