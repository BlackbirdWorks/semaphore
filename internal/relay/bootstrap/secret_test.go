package bootstrap_test

import (
	"bytes"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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
		"TOKEN": testsecret.Decode("ZnJvbS1lbnY="),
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
		{
			name: "env",
			doc:  "{fromEnv: TOKEN}",
			opts: options(env, files, false),
			want: testsecret.Decode("ZnJvbS1lbnY="),
		},
		{name: "file", doc: "{fromFile: /run/token}", opts: options(env, files, false), want: "from-file"},
		{name: "inline", doc: "plain", opts: options(env, files, false), want: "plain", wantInline: true},
		{
			name:    "env missing",
			doc:     "{fromEnv: NOPE}",
			opts:    options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name: "no environment",
			doc:  "{fromEnv: TOKEN}",
			opts: bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name:    "file missing",
			doc:     "{fromFile: /none}",
			opts:    options(env, files, false),
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name: noReader,
			doc:  "{fromFile: /run/token}",
			opts: bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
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

			opts := bootstrap.LoadOptions{
				LookupEnv: func(name string) (string, bool) {
					return tcase.value, name == "VAR_B64"
				},
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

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
		).Resolve(bootstrap.LoadOptions{
			LookupEnv:          func(string) (string, bool) { return "", false },
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
		require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
		assert.Contains(t, err.Error(), "environment variable NOPE is not set")
	})

	t.Run("no environment", func(t *testing.T) {
		t.Parallel()

		_, err := secretOf(t, "{fromEnvB64: NOPE}").Resolve(bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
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

	asJSON, err := jsonv2.Marshal(r, jsonkit.Wire())
	require.NoError(t, err)

	text, err := r.MarshalText()
	require.NoError(t, err)

	var logs bytes.Buffer

	slog.New(slog.NewJSONHandler(&logs, nil)).Info("resolved", slog.Any(tcSecret(), r))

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

const exhaustiveCanary = "CANARY-exhaustive-5e1f"

// secretLeafKey names a position of a secret by the Go struct that holds it, and whether it is in a list or map.
func secretLeafKey(owner reflect.Type, name string, fieldType reflect.Type) (string, bool) {
	suffix := ""

	for fieldType.Kind() == reflect.Pointer || fieldType.Kind() == reflect.Slice ||
		fieldType.Kind() == reflect.Array || fieldType.Kind() == reflect.Map {
		switch {
		case fieldType.Kind() == reflect.Slice || fieldType.Kind() == reflect.Array:
			suffix = "[]"
		case fieldType.Kind() == reflect.Map:
			suffix = "[*]"
		}

		fieldType = fieldType.Elem()
	}

	if fieldType == reflect.TypeFor[bootstrap.Secret]() || fieldType == reflect.TypeFor[bootstrap.AdminKey]() {
		return owner.Name() + "." + name + suffix, true
	}

	return "", false
}

// findSecretPositions walks the type of the configuration and returns every field that holds a Secret or an
// AdminKey, directly or in a pointer, a list or a map, in any struct reachable from it.
func findSecretPositions(root reflect.Type, seen map[reflect.Type]bool, out map[string]bool) {
	for root.Kind() == reflect.Pointer || root.Kind() == reflect.Slice || root.Kind() == reflect.Array ||
		root.Kind() == reflect.Map {
		root = root.Elem()
	}

	if root.Kind() != reflect.Struct || seen[root] {
		return
	}

	seen[root] = true

	for field := range root.Fields() {
		if !field.IsExported() {
			continue
		}

		if key, isSecret := secretLeafKey(root, field.Name, field.Type); isSecret {
			out[key] = true

			continue
		}

		findSecretPositions(field.Type, seen, out)
	}
}

// secretFixture is a minimal valid document that sets a secret position. The builder gets the name of the
// resource and the YAML of every secret value.
type secretFixture struct {
	build func(resource, value string) string
	name  string
	// writes is the exact list of secret positions the document sets, one entry per secret
	writes []string
	// noFromFile leaves out the fromFile variant: the position refuses that reference (the files of a pair are
	// certFile and keyFile)
	noFromFile bool
}

// variantsOf is the variants a fixture accepts.
func variantsOf(fixture *secretFixture) []secretVariant {
	var out []secretVariant

	for _, variant := range secretVariants() {
		if variant.name != "fromFile" || !fixture.noFromFile {
			out = append(out, variant)
		}
	}

	return out
}

func credentialsFixtures(extra string, writes ...string) []secretFixture {
	out := make([]secretFixture, 0, 4)

	for _, connType := range []string{"s3", "kinesis", "sqs", "redshift"} {
		out = append(out, secretFixture{
			name:   connType,
			writes: writes,
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: " + connType + ", region: r, credentials: {" +
					strings.ReplaceAll(extra, "V", value) + "}}\n"
			},
		})
	}

	return out
}

func storeFixture(kind string, writes ...string) secretFixture {
	return secretFixture{
		name:   kind,
		writes: writes,
		build: func(resource, value string) string {
			return "connections:\n  " + resource + ": {type: " + kind + ", addresses: [\"h:1\"], password: " + value + "}\n"
		},
	}
}

// sentinelFixture is a connection that finds its master through sentinels, with the password of the master and the one
// of the sentinels.
func sentinelFixture(kind string, writes ...string) secretFixture {
	return secretFixture{
		name:   kind + " sentinel",
		writes: writes,
		build: func(resource, value string) string {
			return "connections:\n  " + resource + ": {type: " + kind + ", password: " + value +
				", sentinel: {masterName: m, addresses: [\"s:1\"], username: u, password: " + value + "}}\n"
		},
	}
}

func tlsFixture(writes ...string) secretFixture {
	return secretFixture{
		name:       "tls",
		writes:     writes,
		noFromFile: true,
		build: func(resource, value string) string {
			return "server: {listeners: [{name: " + resource + ", address: \":1031\", protocols: [h2], tls: {cert: " +
				value + ", key: " + value + "}}]}\n"
		},
	}
}

func exporterFixture(kind, keys string, writes ...string) secretFixture {
	return secretFixture{
		name:   kind,
		writes: writes,
		build: func(resource, value string) string {
			return "exporters:\n  " + resource + ": {kind: " + kind + ", " + strings.ReplaceAll(
				keys,
				"V",
				value,
			) + "}\n"
		},
	}
}

func notifierFixture(kind, keys string, writes ...string) secretFixture {
	return secretFixture{
		name:   kind,
		writes: writes,
		build: func(resource, value string) string {
			return "notifiers:\n  " + resource + ": {kind: " + kind + ", " + strings.ReplaceAll(
				keys,
				"V",
				value,
			) + "}\n"
		},
	}
}

// secretRules is the table of fixtures, by position. Adding a Secret to any struct of the configuration fails
// TestEverySecretPositionHasAFixture until a rule is written here.
// posHTTPHeaders is the position of the header secrets of an http connection.
const posHTTPHeaders = "HTTPConnection.Headers[*]"

func secretRules() map[string][]secretFixture {
	static := "type: static, accessKeyId: V, secretAccessKey: V"
	staticWrites := []string{"Credentials.AccessKeyID", "Credentials.SecretAccessKey"}
	webhookURL := []string{"Exporter.EndpointURL"}

	return map[string][]secretFixture{
		"Auth.AdminKeys[]": {{
			name: "admin", writes: []string{"Auth.AdminKeys[]"},
			build: func(_, value string) string { return "auth: {adminKeys: [" + value + "]}\n" },
		}},
		"Credentials.AccessKeyID":     credentialsFixtures(static, staticWrites...),
		"Credentials.SecretAccessKey": credentialsFixtures(static, staticWrites...),
		"Credentials.SessionToken": credentialsFixtures(static+", sessionToken: V",
			"Credentials.AccessKeyID", "Credentials.SecretAccessKey", "Credentials.SessionToken"),
		"Credentials.ExternalID": credentialsFixtures("type: assumeRole, roleArn: r, externalId: V",
			"Credentials.ExternalID"),
		"TLS.Cert":                  {tlsFixture("TLS.Cert", "TLS.Key")},
		"TLS.Key":                   {tlsFixture("TLS.Cert", "TLS.Key")},
		"RedisConnection.Password":  {storeFixture("redis", "RedisConnection.Password")},
		"ValkeyConnection.Password": {storeFixture("valkey", "ValkeyConnection.Password")},
		"StoreSentinel.Password": {
			sentinelFixture("redis", "RedisConnection.Password", "StoreSentinel.Password"),
			sentinelFixture("valkey", "ValkeyConnection.Password", "StoreSentinel.Password"),
		},
		"GoogleStorageConnection.CredentialsJSON": {{
			name: "googleStorage", writes: []string{"GoogleStorageConnection.CredentialsJSON"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: googleStorage, bucket: b, credentialsJson: " + value + "}\n"
			},
		}},
		"AzureBlobStorageConnection.AccountKey": {{
			name: "azureBlobStorage", writes: []string{"AzureBlobStorageConnection.AccountKey"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: azureBlobStorage, accountName: a, container: c, accountKey: " +
					value + "}\n"
			},
		}},
		"MongoDBConnection.URI": {{
			name: "mongodb", writes: []string{"MongoDBConnection.URI"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: mongodb, database: flags, uri: " + value + "}\n"
			},
		}},
		"PostgreSQLConnection.URI": {{
			name: "postgresql", writes: []string{"PostgreSQLConnection.URI"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: postgresql, uri: " + value + "}\n"
			},
		}},
		"GitHubConnection.GithubToken": {{
			name: "github", writes: []string{"GitHubConnection.GithubToken"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: github, repositorySlug: acme/flags, githubToken: " +
					value + "}\n"
			},
		}},
		"GitHubConnection.AppPrivateKey": {{
			name: "github app", writes: []string{"GitHubConnection.AppPrivateKey"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: github, repositorySlug: acme/flags, appId: 1, " +
					"installationId: 2, appPrivateKey: " + value + "}\n"
			},
		}},
		"GitLabConnection.GitlabToken": {{
			name: "gitlab", writes: []string{"GitLabConnection.GitlabToken"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: gitlab, repositorySlug: acme/flags, gitlabToken: " +
					value + "}\n"
			},
		}},
		"BitbucketConnection.BitbucketToken": {{
			name: "bitbucket", writes: []string{"BitbucketConnection.BitbucketToken"},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: bitbucket, repositorySlug: acme/flags, bitbucketToken: " +
					value + "}\n"
			},
		}},
		posHTTPHeaders: {{
			name:   "http",
			writes: []string{posHTTPHeaders, posHTTPHeaders},
			build: func(resource, value string) string {
				return "connections:\n  " + resource + ": {type: http, url: \"https://h.example/c\", headers: {A: " +
					value + ", B: " + value + "}}\n"
			},
		}},
		"Exporter.EndpointURL": {exporterFixture("webhook", "endpointUrl: V", webhookURL...)},
		"Exporter.Secret": {exporterFixture("webhook", "endpointUrl: V, secret: V",
			"Exporter.EndpointURL", "Exporter.Secret")},
		"Exporter.Headers[*]": {exporterFixture("webhook", "endpointUrl: V, headers: {A: V, B: V}",
			"Exporter.EndpointURL", "Exporter.Headers[*]", "Exporter.Headers[*]")},
		"Exporter.GoogleCredentials": {
			exporterFixture("googleStorage", "bucket: b, googleCredentials: V", "Exporter.GoogleCredentials"),
			exporterFixture("pubsub", "projectId: p, topic: t, googleCredentials: V", "Exporter.GoogleCredentials"),
			exporterFixture(
				"bigquery",
				"projectId: p, datasetId: d, googleCredentials: V",
				"Exporter.GoogleCredentials",
			),
		},
		"Exporter.AccountKey": {exporterFixture("azureBlobStorage", "accountName: a, container: c, accountKey: V",
			"Exporter.AccountKey")},
		"KafkaSASL.Password": {exporterFixture("kafka",
			"kafka: {topic: t, addresses: [\"h:1\"], net: {sasl: {user: u, password: V}}}", "KafkaSASL.Password")},
		"KafkaGSSAPI.Password": {exporterFixture("kafka",
			"kafka: {topic: t, addresses: [\"h:1\"], net: {sasl: {mechanism: GSSAPI, gssapi: {password: V}}}}",
			"KafkaGSSAPI.Password")},
		"Notifier.WebhookURL": {
			notifierFixture("slack", "webhookUrl: V", "Notifier.WebhookURL"),
			notifierFixture("microsoftteams", "webhookUrl: V", "Notifier.WebhookURL"),
			notifierFixture("discord", "webhookUrl: V", "Notifier.WebhookURL"),
		},
		"Notifier.EndpointURL": {notifierFixture("webhook", "endpointUrl: V", "Notifier.EndpointURL")},
		"Notifier.Secret": {notifierFixture("webhook", "endpointUrl: V, secret: V",
			"Notifier.EndpointURL", "Notifier.Secret")},
		"Notifier.Headers[*]": {notifierFixture("webhook", "endpointUrl: V, headers: {A: V, B: V}",
			"Notifier.EndpointURL", "Notifier.Headers[*]", "Notifier.Headers[*]")},
	}
}

// TestEverySecretPositionHasAFixture until a rule is written here.

// TestEverySecretPositionHasAFixture is the completeness guard: the positions found by reflection and the
// positions that have a fixture are the same set.
func TestEverySecretPositionHasAFixture(t *testing.T) {
	t.Parallel()

	found := map[string]bool{}
	findSecretPositions(reflect.TypeFor[bootstrap.Config](), map[reflect.Type]bool{}, found)

	rules := secretRules()

	assert.ElementsMatch(t, slices.Sorted(maps.Keys(found)), slices.Sorted(maps.Keys(rules)),
		"a Secret field without a fixture rule, or a rule for a field that is not a Secret")

	for key, fixtures := range rules {
		assert.NotEmpty(t, fixtures, key)

		for _, fixture := range fixtures {
			assert.Contains(t, fixture.writes, key, "the fixture writes the position it is the rule of")
		}
	}
}

// secretVariant is how the secret values of a document are written.
type secretVariant struct {
	name   string
	value  string
	inline bool
}

func secretVariants() []secretVariant {
	return []secretVariant{
		{name: "inline", value: exhaustiveCanary, inline: true},
		{name: "fromEnv", value: "{fromEnv: CANARYVAR}"},
		{name: "fromEnvB64", value: "{fromEnvB64: CANARYVAR_B64}"},
		{name: "fromFile", value: "{fromFile: /run/canary}"},
	}
}

// exhaustiveOptions resolves every environment variable and every file to the canary, except the override
// variables, which are validated settings.
func exhaustiveOptions(inline bool) bootstrap.LoadOptions {
	return bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if isOverrideName(name) {
				return "", false
			}

			if strings.HasSuffix(name, "_B64") {
				return base64.StdEncoding.EncodeToString([]byte(exhaustiveCanary)), true
			}

			return exhaustiveCanary, true
		},
		ReadFile:           func(string) ([]byte, error) { return []byte(exhaustiveCanary), nil },
		AllowInlineSecrets: inline,
		SkipRelayChecks:    false,
	}
}

// heldSecret is a secret of a loaded configuration and the struct that holds it.
type heldSecret struct {
	holder reflect.Value
	key    string
	secret bootstrap.Secret
}

// collectSecrets walks a loaded configuration and returns every set secret, with the struct that holds it and
// its position, named like the positions found in the type.
func collectSecrets(value, holder reflect.Value, key string, out *[]heldSecret) {
	switch {
	case value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface:
		if !value.IsNil() {
			collectSecrets(value.Elem(), holder, key, out)
		}
	case value.Kind() == reflect.Slice || value.Kind() == reflect.Array:
		for i := range value.Len() {
			collectSecrets(value.Index(i), holder, key+"[]", out)
		}
	case value.Kind() == reflect.Map:
		for _, name := range value.MapKeys() {
			collectSecrets(value.MapIndex(name), holder, key+"[*]", out)
		}
	case value.Kind() == reflect.Struct:
		collectStruct(value, holder, key, out)
	}
}

func collectStruct(value, holder reflect.Value, key string, out *[]heldSecret) {
	switch value.Type() {
	case reflect.TypeFor[bootstrap.Secret]():
		secret, _ := reflect.TypeAssert[bootstrap.Secret](value)
		if secret.IsSet() {
			*out = append(*out, heldSecret{holder: holder, key: key, secret: secret})
		}
	case reflect.TypeFor[bootstrap.AdminKey]():
		collectStruct(value.Field(0), holder, key, out)
	default:
		for i := range value.NumField() {
			field := value.Type().Field(i)
			if field.IsExported() {
				collectSecrets(value.Field(i), value, value.Type().Name()+"."+field.Name, out)
			}
		}
	}
}

func exhaustiveVerbs() []string {
	return []string{"%v", fmtPlus, fmtGo, "%s", "%q", "%x", "%d", "%10.3s", "%-20v"}
}

// formatsOf is every way the test knows to turn a value into text.
func formatsOf(tb testing.TB, value any) map[string]string {
	tb.Helper()

	out := map[string]string{}

	for _, verb := range exhaustiveVerbs() {
		out["fmt "+verb] = fmt.Sprintf(verb, value)
	}

	asJSON, err := jsonv2.Marshal(value, jsonkit.Wire())
	require.NoError(tb, err)

	out["json"] = string(asJSON)

	asYAML, err := yaml.Marshal(value)
	require.NoError(tb, err)

	out["yaml"] = string(asYAML)

	var text, jsonLog bytes.Buffer

	slog.New(slog.NewTextHandler(&text, nil)).Info("value", slog.Any("value", value))
	slog.New(slog.NewJSONHandler(&jsonLog, nil)).Info("value", slog.Any("value", value))

	out["slog text"], out["slog json"] = text.String(), jsonLog.String()

	return out
}

// runSecretFixture loads the document, resolves every secret, and checks that the canary is in no text of the
// configuration, of the struct that holds the secret, or of the resolved secret, while Reveal returns it.
func runSecretFixture(t *testing.T, doc string, writes []string, variant secretVariant) int {
	t.Helper()

	opts := exhaustiveOptions(variant.inline)

	cfg, err := bootstrap.Parse([]byte("version: 2\n"+doc), nil, opts)
	require.NoError(t, err, doc)

	var held []heldSecret

	collectSecrets(reflect.ValueOf(cfg), reflect.ValueOf(cfg).Elem(), "", &held)

	// the secrets found in the loaded configuration are exactly the ones the fixture writes: a secret that the
	// loader drops fails here
	foundKeys := make([]string, 0, len(held))
	for _, item := range held {
		foundKeys = append(foundKeys, item.key)
	}

	assert.ElementsMatch(t, writes, foundKeys, "the secrets of the loaded configuration: %s", doc)

	var printed bytes.Buffer

	require.NoError(t, cfg.Print(&printed))
	assert.NotContains(t, printed.String(), exhaustiveCanary, "Print of:\n%s", doc)

	texts := formatsOf(t, cfg)

	for _, item := range held {
		resolved, resolveErr := item.secret.Resolve(opts)
		require.NoError(t, resolveErr, doc)
		require.Equal(t, exhaustiveCanary, resolved.Reveal(), "the secret was resolved: %s", doc)

		for label, text := range formatsOf(t, resolved) {
			assert.NotContains(t, text, exhaustiveCanary, "resolved secret, %s, of:\n%s", label, doc)
		}

		for label, text := range formatsOf(t, item.holder.Interface()) {
			assert.NotContains(t, text, exhaustiveCanary, "holder %s, %s, of:\n%s", item.holder.Type(), label, doc)
		}
	}

	for label, text := range texts {
		assert.NotContains(t, text, exhaustiveCanary, "configuration, %s, of:\n%s", label, doc)
	}

	return len(held)
}

// TestNoSecretPositionLeaks generates a document for every secret position of every connection type,
// credentials type, exporter kind and notifier kind, in three variants, under several resource names, and
// checks that the resolved value is never printed.
func TestNoSecretPositionLeaks(t *testing.T) {
	t.Parallel()

	resources := []string{"a", "meta", "headers", "secret", "auth", "credentials"}

	var documents int

	for _, key := range slices.Sorted(maps.Keys(secretRules())) {
		for _, fixture := range secretRules()[key] {
			for _, variant := range variantsOf(&fixture) {
				for _, resource := range resources {
					documents++

					t.Run(key+"/"+fixture.name+"/"+variant.name+"/"+resource, func(t *testing.T) {
						t.Parallel()

						secrets := runSecretFixture(t, fixture.build(resource, variant.value), fixture.writes, variant)
						assert.Len(t, fixture.writes, secrets)
					})
				}
			}
		}
	}

	// the number of documents is the product of the table: a table that shrinks fails here
	want := 0

	for _, fixtures := range secretRules() {
		for _, fixture := range fixtures {
			want += len(variantsOf(&fixture)) * len(resources)
		}
	}

	assert.Equal(t, want, documents)
	assert.Greater(t, documents, 300, "the generated corpus")
}
