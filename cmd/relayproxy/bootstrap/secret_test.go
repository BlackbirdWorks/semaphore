package bootstrap_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

func secretOf(t *testing.T, doc string) bootstrap.Secret {
	t.Helper()

	var s bootstrap.Secret

	require.NoError(t, yaml.Unmarshal([]byte(doc), &s))

	return s
}

func TestSecretResolve(t *testing.T) {
	t.Parallel()

	const pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"

	std := base64.StdEncoding.EncodeToString([]byte(pem))
	wrapped := std[:20] + "\r\n" + std[20:40] + "\n" + std[40:] + "\n"
	urlSafe := base64.URLEncoding.EncodeToString([]byte("\xfb\xff\xbe?>"))
	uuid := "9b2f6c52-7d0e-4f0e-8a51-0f3c2f8d6a11"

	env := envMap{
		"TOKEN":       "from-env",
		"B64_STD":     std,
		"B64_RAW":     base64.RawStdEncoding.EncodeToString([]byte(pem)),
		"B64_URL":     urlSafe,
		"B64_WRAPPED": wrapped,
		"B64_SPACED":  "  \t" + std + " \n\n",
		"B64_UUID":    base64.StdEncoding.EncodeToString([]byte(uuid)),
		"B64_BAD":     "SECRET*value!",
		"B64_ODD":     "QUJDR",
		"B64_EMPTY":   "",
		"B64_BLANK":   " \n",
	}
	files := fileMap{"/run/token": "from-file\n"}

	tests := []struct {
		name       string
		doc        string
		want       string
		wantNoText string // a text that the error must not contain
		wantText   string
		wantErr    error
		opts       bootstrap.LoadOptions
		wantInline bool
	}{
		{name: "env", doc: "{fromEnv: TOKEN}", opts: options(env, files, false), want: "from-env"},
		{name: "file", doc: "{fromFile: /run/token}", opts: options(env, files, false), want: "from-file"},
		{name: "inline", doc: "plain", opts: options(env, files, false), want: "plain", wantInline: true},
		{
			name:    "env missing",
			doc:     "{fromEnv: NOPE}",
			opts:    options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name:    "no environment",
			doc:     "{fromEnv: TOKEN}",
			opts:    bootstrap.LoadOptions{},
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name:    "file missing",
			doc:     "{fromFile: /none}",
			opts:    options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name:    noReader,
			doc:     "{fromFile: /run/token}",
			opts:    bootstrap.LoadOptions{},
			wantErr: bootstrap.ErrNoReader,
		},
		{name: "b64 standard", doc: "{fromEnvB64: B64_STD}", opts: options(env, files, false), want: pem},
		{name: "b64 without padding", doc: "{fromEnvB64: B64_RAW}", opts: options(env, files, false), want: pem},
		{name: "b64 url-safe", doc: "{fromEnvB64: B64_URL}", opts: options(env, files, false), want: "\xfb\xff\xbe?>"},
		{name: "b64 wrapped lines", doc: "{fromEnvB64: B64_WRAPPED}", opts: options(env, files, false), want: pem},
		{
			name: "b64 surrounding white space",
			doc:  "{fromEnvB64: B64_SPACED}",
			opts: options(env, files, false),
			want: pem,
		},
		{name: "b64 uuid key", doc: "{fromEnvB64: B64_UUID}", opts: options(env, files, false), want: uuid},
		{name: "b64 empty", doc: "{fromEnvB64: B64_EMPTY}", opts: options(env, files, false), want: ""},
		{name: "b64 white space only", doc: "{fromEnvB64: B64_BLANK}", opts: options(env, files, false), want: ""},
		{
			name: "b64 invalid characters", doc: "{fromEnvB64: B64_BAD}", opts: options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved, wantText: "environment variable B64_BAD is not valid base64",
			wantNoText: "SECRET",
		},
		{
			name: "b64 invalid length", doc: "{fromEnvB64: B64_ODD}", opts: options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved, wantText: "environment variable B64_ODD is not valid base64",
			wantNoText: "QUJDR",
		},
		{
			name: "b64 unset", doc: "{fromEnvB64: NOPE}", opts: options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved, wantText: "environment variable NOPE is not set",
		},
		{
			name: "b64 no environment", doc: "{fromEnvB64: B64_STD}", opts: bootstrap.LoadOptions{},
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{name: "unset", doc: "null", opts: options(env, files, false), wantErr: bootstrap.ErrSecretUnresolved},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			sec := secretOf(t, tcase.doc)
			assert.Equal(t, tcase.wantInline, sec.IsInline())

			got, err := sec.Resolve(tcase.opts)
			if tcase.wantErr != nil {
				require.ErrorIs(t, err, tcase.wantErr)
				assert.Contains(t, err.Error(), tcase.wantText)

				if tcase.wantNoText != "" {
					assert.NotContains(t, err.Error(), tcase.wantNoText)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tcase.want, got.Reveal())

			if name, ok := sec.EnvName(); ok {
				assert.Contains(t, tcase.doc, name)
			}
		})
	}
}

func TestSecretRejectsBadForms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		doc      string
		wantText string
	}{
		{doc: "{}"},
		{doc: "{fromEnv: A, fromFile: B}", wantText: "got fromEnv, fromFile"},
		{doc: "{fromEnv: A, fromEnvB64: B}", wantText: "got fromEnv, fromEnvB64"},
		{doc: "{fromEnvB64: A, fromFile: B}", wantText: "got fromEnvB64, fromFile"},
		{doc: "{other: A}"},
		{doc: "[a]"},
		{doc: "{fromEnv: ''}"},
		{doc: "{fromEnvB64: ''}"},
	}

	for _, tcase := range tests {
		t.Run(tcase.doc, func(t *testing.T) {
			t.Parallel()

			var s bootstrap.Secret

			err := yaml.Unmarshal([]byte(tcase.doc), &s)
			require.ErrorIs(t, err, bootstrap.ErrInvalidSecret)
			assert.Contains(t, err.Error(), tcase.wantText)
		})
	}
}

func TestResolvedSecretNeverPrints(t *testing.T) {
	t.Parallel()

	const sentinel = "SENTINEL-resolved-value"

	r, err := secretOf(t, "{fromEnv: T}").Resolve(options(envMap{"T": sentinel}, nil, false))
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(r)
	require.NoError(t, err)

	asJSON, err := json.Marshal(r)
	require.NoError(t, err)

	text, err := r.MarshalText()
	require.NoError(t, err)

	var logs bytes.Buffer

	slog.New(slog.NewJSONHandler(&logs, nil)).Info("resolved", slog.Any(tcSecret, r))

	tests := []struct {
		name string
		got  string
	}{
		{name: "String", got: r.String()},
		{name: "%v", got: r.String()},
		{name: fmtPlus, got: fmt.Sprintf(fmtPlus, r)},
		{name: fmtGo, got: fmt.Sprintf(fmtGo, r)},
		{name: "%s", got: r.String()},
		{name: "%q", got: fmt.Sprintf("%q", r)},
		{name: "MarshalText", got: string(text)},
		{name: "YAML", got: string(asYAML)},
		{name: "JSON", got: string(asJSON)},
		{name: "slog", got: logs.String()},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, tcase.got, bootstrap.RedactedValue)
			assert.NotContains(t, tcase.got, sentinel)
		})
	}

	assert.Equal(t, sentinel, r.Reveal())
}
