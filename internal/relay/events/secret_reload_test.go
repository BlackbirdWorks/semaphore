package events_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	envHeader     = "HDR"
	reloadEntries = `exporters:
  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}, headers: {X: {fromEnv: HDR}}}
notifiers:
  n: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}}
`
	reloadEntriesMeta = `exporters:
  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}, headers: {X: {fromEnv: HDR}}, meta: {a: b}}
notifiers:
  n: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}, meta: {a: b}}
`
	reloadConnections = `version: 2
connections:
  v: {type: valkey, addresses: ["127.0.0.1:2"], password: {fromEnv: SECRET}}
  r: {type: redis, addresses: ["127.0.0.1:2"], password: {fromEnv: SECRET}}
  p: {type: postgresql, uri: {fromEnv: SECRET}}
  m: {type: mongodb, uri: {fromEnv: SECRET}, database: flags}
`
)

// reloadStore is an entry of a usage exporter on a connection of [reloadConnections].
func reloadStore(kind, connection string) string {
	return "exporters:\n  e: {kind: " + kind + ", connection: " + connection + ", eventType: usage}\n"
}

func firstSecret() string  { return testsecret.Decode("Zmlyc3Qtc2VjcmV0LXZhbHVl") }
func secondSecret() string { return testsecret.Decode("c2Vjb25kLXNlY3JldC12YWx1ZQ==") }

// plainValue is the value of the SECRET variable for a password; uriValue for a connection URI with that password.
func plainValue(secret string) string { return secret }

func uriValue(scheme string) func(string) string {
	return func(secret string) string { return scheme + "://usr:" + secret + "@127.0.0.1:1/dbname" }
}

// secretTraces are the forms in which a secret could show in a log line: itself, base64 and an unkeyed digest.
func secretTraces(values ...string) []string {
	out := make([]string, 0, 3*len(values))

	for _, value := range values {
		sum := sha256.Sum256([]byte(value))
		out = append(out, value, base64.StdEncoding.EncodeToString([]byte(value)), hex.EncodeToString(sum[:]))
	}

	return out
}

// A reload keeps what was built from the same settings and the same secrets and rebuilds it when either changes,
// without a secret or a digest of one in the report or the log.
func TestRuntime_Reload_Secrets(t *testing.T) {
	t.Parallel()

	both := func(kept, replaced []string) events.ReloadReport {
		set := func(name string) events.ReloadSet {
			var out events.ReloadSet

			if kept != nil {
				out.Kept = []string{name}
			}

			if replaced != nil {
				out.Replaced = []string{name}
			}

			return out
		}

		return events.ReloadReport{Exporters: set("e"), Notifiers: set("n")}
	}
	kept := both([]string{}, nil)
	replaced := both(nil, []string{})
	exporterOnly := func(set events.ReloadSet) events.ReloadReport { return events.ReloadReport{Exporters: set} }

	tests := []struct {
		value       func(string) string
		name        string
		connections string
		before      string
		after       string
		changed     string
		want        events.ReloadReport
	}{
		{name: "same settings and secrets", value: plainValue, before: reloadEntries, after: reloadEntries, want: kept},
		{
			name:    "changed signing secret",
			value:   plainValue,
			before:  reloadEntries,
			after:   reloadEntries,
			changed: envSecret(),
			want:    replaced,
		},
		{
			name:    "changed header secret",
			value:   plainValue,
			before:  reloadEntries,
			after:   reloadEntries,
			changed: envHeader,
			want: events.ReloadReport{
				Exporters: events.ReloadSet{Replaced: []string{"e"}},
				Notifiers: events.ReloadSet{Kept: []string{"n"}},
			},
		},
		{name: "changed setting", value: plainValue, before: reloadEntries, after: reloadEntriesMeta, want: replaced},
		{
			name: "valkey same connection secret", connections: reloadConnections, value: plainValue,
			before: reloadStore("valkey", "v"), after: reloadStore("valkey", "v"),
			want: exporterOnly(events.ReloadSet{Kept: []string{"e"}}),
		},
		{
			name: "valkey changed connection secret", connections: reloadConnections, value: plainValue,
			before: reloadStore("valkey", "v"), after: reloadStore("valkey", "v"), changed: envSecret(),
			want: exporterOnly(events.ReloadSet{Replaced: []string{"e"}}),
		},
		{
			name: "redis same connection secret", connections: reloadConnections, value: plainValue,
			before: reloadStore("redis", "r"), after: reloadStore("redis", "r"),
			want: exporterOnly(events.ReloadSet{Kept: []string{"e"}}),
		},
		{
			name: "redis changed connection secret", connections: reloadConnections, value: plainValue,
			before: reloadStore("redis", "r"), after: reloadStore("redis", "r"), changed: envSecret(),
			want: exporterOnly(events.ReloadSet{Replaced: []string{"e"}}),
		},
		{
			name: "postgresql same connection secret", connections: reloadConnections, value: uriValue("postgres"),
			before: reloadStore("postgresql", "p"), after: reloadStore("postgresql", "p"),
			want: exporterOnly(events.ReloadSet{Kept: []string{"e"}}),
		},
		{
			name: "postgresql changed connection secret", connections: reloadConnections, value: uriValue("postgres"),
			before: reloadStore("postgresql", "p"), after: reloadStore("postgresql", "p"), changed: envSecret(),
			want: exporterOnly(events.ReloadSet{Replaced: []string{"e"}}),
		},
		{
			name: "mongodb same connection secret", connections: reloadConnections, value: uriValue("mongodb"),
			before: reloadStore("mongodb", "m"), after: reloadStore("mongodb", "m"),
			want: exporterOnly(events.ReloadSet{Kept: []string{"e"}}),
		},
		{
			name: "mongodb changed connection secret", connections: reloadConnections, value: uriValue("mongodb"),
			before: reloadStore("mongodb", "m"), after: reloadStore("mongodb", "m"), changed: envSecret(),
			want: exporterOnly(events.ReloadSet{Replaced: []string{"e"}}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			header := tt.connections
			if header == "" {
				header = "version: 2\n"
			}

			env := map[string]string{envURL: hookURL, envSecret(): tt.value(firstSecret()), envHeader: firstSecret()}
			before, opts := parseDoc(t, header+tt.before, env)
			after, _ := parseDoc(t, header+tt.after, env)

			out := &lockedBuffer{}
			runtime := events.NewRuntime(&events.RuntimeConfig{
				Logger: textLogger(out), Builder: events.Builder{Secrets: opts},
			})
			require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
			shutdownOnCleanup(t, runtime)

			_, err := runtime.Reload(t.Context(), events.SpecsFrom(before))
			require.NoError(t, err)

			if tt.changed != "" {
				env[tt.changed] = tt.value(secondSecret())
			}

			got, err := runtime.Reload(t.Context(), events.SpecsFrom(after))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			text := out.String() + fmt.Sprintf("%+v", got)
			for _, trace := range secretTraces(firstSecret(), secondSecret()) {
				assert.NotContains(t, text, trace)
			}
		})
	}
}

// The identity that a definition shows is the same for two specs that differ only in secret values.
func TestBuilder_Identity_Secrets(t *testing.T) {
	t.Parallel()

	identities := func(t *testing.T, body, value string) []string {
		t.Helper()

		cfg, opts := parseDoc(t, "version: 2\n"+body,
			map[string]string{envURL: hookURL, envSecret(): value, envHeader: value})
		builder := events.Builder{Secrets: opts}

		exporters, err := builder.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		notifiers, err := builder.Notifiers(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return []string{exporters[0].Identity, notifiers[0].Identity}
	}

	tests := []struct {
		want   assert.ComparisonAssertionFunc
		name   string
		body   string
		secret string
	}{
		{name: "only the secrets differ", body: reloadEntries, secret: secondSecret(), want: assert.Equal},
		{name: "a setting differs", body: reloadEntriesMeta, secret: firstSecret(), want: assert.NotEqual},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := identities(t, reloadEntries, firstSecret())
			got := identities(t, tt.body, tt.secret)

			for i := range base {
				tt.want(t, base[i], got[i])
			}
		})
	}
}

// The errors of an exporter the builder made still hide the secrets of its entry.
func TestBuilder_Exporters_ScrubsSecrets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		env  string
		want string
	}{
		{name: "the signing secret", env: envSecret(), want: "echo [REDACTED]: "},
		{name: "a header secret", env: envHeader, want: "echo [REDACTED]: "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := map[string]string{envURL: hookURL, envSecret(): "", envHeader: ""}
			env[tt.env] = firstSecret()
			cfg, opts := parseDoc(t, "version: 2\n"+reloadEntries, env)

			echo := refusingTransport{err: fmt.Errorf("echo %s: %w", firstSecret(), errRefused)}
			built, err := events.Builder{Secrets: opts, Seams: &events.ClientSeams{RoundTripper: echo}}.
				Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			err = built[0].Config.Exporter.Export(context.Background(), nil)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), firstSecret())
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

// A usage reader is kept while the secrets of its entry are the same, and opened again when one changes.
func TestRuntime_UsageReader_Secrets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		after     string
		wantOpens int32
	}{
		{name: "same secret", after: firstSecret(), wantOpens: 1},
		{name: "changed secret", after: secondSecret(), wantOpens: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			uri := func(password string) string { return "postgres://usr:" + password + "@127.0.0.1:1/dbname" }
			env := map[string]string{envPGURI: uri(firstSecret())}
			cfg, opts := parseDoc(t,
				postgresConnections+"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n", env)

			var opens atomic.Int32

			runtime := events.NewRuntime(&events.RuntimeConfig{Builder: events.Builder{
				Secrets: opts,
				PostgresReader: func() (events.PostgresReaderPool, error) {
					opens.Add(1)

					return &fakePool{}, nil
				},
			}})
			require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
			shutdownOnCleanup(t, runtime)

			read := func() {
				_, err := runtime.Reload(t.Context(), events.SpecsFrom(cfg))
				require.NoError(t, err)

				_, _, err = runtime.UsageReader(t.Context(), "e")
				require.NoError(t, err)
			}

			read()

			env[envPGURI] = uri(tt.after)

			read()
			assert.Equal(t, tt.wantOpens, opens.Load())
		})
	}
}
