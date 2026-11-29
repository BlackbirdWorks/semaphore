package bootstrap_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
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

	env := envMap{
		"TOKEN": "from-env",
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

func TestSecretResolveFromEnvB64(t *testing.T) {
	t.Parallel()

	const (
		pem  = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
		uuid = "9b2f6c52-7d0e-4f0e-8a51-0f3c2f8d6a11"
	)

	pemTrimmed := strings.TrimRight(pem, "\n") // a decoded value loses trailing line breaks, as fromFile
	std := base64.StdEncoding.EncodeToString([]byte(pem))
	wrapped := std[:20] + "\r\n" + std[20:40] + "\n" + std[40:] + "\n"
	enc := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

	tests := []struct {
		name    string
		value   string
		want    string
		wantErr bool
	}{
		{name: "standard", value: std, want: pemTrimmed},
		{name: "without padding", value: base64.RawStdEncoding.EncodeToString([]byte(pem)), want: pemTrimmed},
		{name: "url-safe", value: base64.URLEncoding.EncodeToString([]byte("\xfb\xff\xbe?>")), want: "\xfb\xff\xbe?>"},
		{name: "wrapped lines", value: wrapped, want: pemTrimmed},
		{name: "surrounding white space", value: "  \t" + std + " \n\n", want: pemTrimmed},
		{name: "uuid key", value: enc(uuid), want: uuid},
		{name: "empty variable", value: "", want: ""},
		{name: "white space only", value: " \n", want: ""},
		{name: "trailing line break removed", value: enc("token-1\r\n\n"), want: "token-1"},
		{name: "line break only", value: enc("\n"), want: ""},
		{name: "binary kept", value: enc("a\x00b\xff"), want: "a\x00b\xff"},
		{name: "valid in both alphabets", value: "QUJDRA", want: "ABCD"},
		{name: "one MiB", value: strings.Repeat("QUJD", 1<<18), want: strings.Repeat("ABC", 1<<18)},
		{name: "padding one", value: "QUI=", want: "AB"},
		{name: "padding two", value: "QQ==", want: "A"},
		{name: "unpadded short group", value: "QUI", want: "AB"},
		{name: "invalid characters", value: "SECRET*value!", wantErr: true},
		{name: "invalid length", value: "QUJDR", wantErr: true},
		{name: "mixed alphabets", value: "+_+_", wantErr: true},
		{name: "padding in the middle", value: "QUJD=QUJD", wantErr: true},
		{name: "two groups padded", value: "QQ==QQ==", wantErr: true},
		{name: "only padding", value: "====", wantErr: true},
		{name: "one padding character", value: "=", wantErr: true},
		{name: "excess padding", value: "QUJD====", wantErr: true},
		{name: "padding on a whole group", value: "QUJD=", wantErr: true},
		{name: "wrong padding count", value: "QQ=", wantErr: true},
		{name: "three padding characters", value: "Q===", wantErr: true},
		{name: "no-break space", value: "QUJD\u00a0", wantErr: true},
		{name: "zero-width space", value: "QUJD\u200b", wantErr: true},
		{name: "vertical tab", value: "QUJD\v", wantErr: true},
		{name: "form feed", value: "QUJD\f", wantErr: true},
		{name: "byte order mark", value: "\ufeffQUJD", wantErr: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
				return tcase.value, name == "VAR_B64"
			}}

			sec := secretOf(t, "{fromEnvB64: VAR_B64}")

			got, err := sec.Resolve(opts)
			if tcase.wantErr {
				require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
				assert.EqualError(t, err, "secret cannot be resolved: environment variable VAR_B64 is not valid base64")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tcase.want, got.Reveal())
		})
	}

	t.Run("unset", func(t *testing.T) {
		t.Parallel()

		_, err := secretOf(
			t,
			"{fromEnvB64: NOPE}",
		).Resolve(bootstrap.LoadOptions{LookupEnv: func(string) (string, bool) { return "", false }})
		require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
		assert.Contains(t, err.Error(), "environment variable NOPE is not set")
	})

	t.Run("no environment", func(t *testing.T) {
		t.Parallel()

		_, err := secretOf(t, "{fromEnvB64: NOPE}").Resolve(bootstrap.LoadOptions{})
		require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
	})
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
