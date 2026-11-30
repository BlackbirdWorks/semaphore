package events_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/exporter"
)

const (
	secretEight = "abcdefgh"
	redacted    = "[REDACTED]"
)

// jsonEscaped encodes a string as JSON, with or without the escaping of HTML characters, and returns it without its
// quotes.
func jsonEscaped(value string, escapeHTML bool) string {
	var out bytes.Buffer

	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(escapeHTML)

	err := enc.Encode(value)
	if err != nil {
		return ""
	}

	return strings.TrimSuffix(strings.TrimSuffix(out.String(), "\n"), `"`)[1:]
}

// echoExporter fails with an error that carries the text it was built with, like an HTTP client that names the
// URL it called.
type echoExporter struct{ err error }

func (echoExporter) IsBulk() bool { return true }

func (e echoExporter) Export(context.Context, *slog.Logger, []exporter.ExportableEvent) error {
	return e.err
}

var errRemote = errors.New("remote refused")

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

			def := events.NewExporterDef(
				"a",
				"file",
				"v1",
				echoExporter{err: tt.err},
				nil,
				exporter.Config{},
				secrets...)

			wrapper, ok := def.Config.Exporter.(exporter.Exporter)
			require.True(t, ok)

			err := wrapper.Export(context.Background(), nil, nil)
			require.Error(t, err)
			assert.Equal(t, tt.want, err.Error())
			require.ErrorIs(t, err, errRemote, "the cause is still reachable")
		})
	}
}

// The wrapper of an exporter prints nothing, in any verb.
func TestNewExporterDef_PrintsNothing(t *testing.T) {
	t.Parallel()

	def := events.NewExporterDef("a", "file", "v1", echoExporter{}, nil, exporter.Config{}, "a-secret-of-some-length")

	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		assert.Equal(t, redacted, fmt.Sprintf(format, def.Config.Exporter), format)
	}
}

// The holder of a sealed value prints nothing and gives the value back to the one that unseals it.
func TestSeal(t *testing.T) {
	t.Parallel()

	sealed := events.Seal("a-secret-url")

	require.Equal(t, "a-secret-url", sealed.Unseal())
	assert.Equal(t, redacted, sealed.String())
	assert.Equal(t, redacted, sealed.GoString())
	assert.Equal(t, redacted, sealed.LogValue().String())
}
