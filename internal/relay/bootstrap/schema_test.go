package bootstrap_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	keyFormat      = "format"
	keyAutoMigrate = "autoMigrate"
)

const (
	envRef  = "{fromEnv: X}"
	slugKey = "repositorySlug"
)

const (
	typeInteger = "integer"
	typeNumber  = "number"
)

// emptyValueCase writes an empty string for one enumerated setting. The loader treats an empty value as unset and
// applies the default, except for the discriminators, which have no default.
type emptyValueCase struct {
	// got reads the effective value from the loaded configuration, for the cases that are accepted
	got         func(*bootstrap.Config) string
	setting     string
	doc         string
	wantDefault string
	wantAccept  bool
}

// yamlKeys lists the yaml keys of a struct, with a sample value and an empty value of the type of each.
type keyCase struct {
	name   string
	value  string
	empty  string
	hasEmp bool
}

// keysSpec is one table case: a base document that is valid, the keys documented as allowed for it besides the
// ones already in the base, and a builder of the document with one more key.
type keysSpec struct {
	build   func(extra string) string
	skip    []string
	allowed []string
}

// schemaChecker is a small JSON Schema validator for the keywords the bootstrap schema uses. The repository has no
// JSON Schema validation dependency and none is added for a test. Patterns that need a lookahead are skipped:
// the regexp package of the standard library does not support them.
type schemaChecker struct {
	defs map[string]any
}

// schemaObject is a decoded JSON object.
type schemaObject = map[string]any

// TestCommittedSchemaIsCurrent fails when .schema/bootstrap-schema.json is stale. Regenerate it with
// go run ./cmd/jsonschema-generator --schema-location .schema/flag-schema.json
// --bootstrap-schema-location .schema/bootstrap-schema.json.
func TestCommittedSchemaIsCurrent(t *testing.T) {
	t.Parallel()

	got, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	want, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	assert.Equal(t, string(want), string(got), "the committed schema is stale: run the jsonschema-generator")
}

// The description of contextEnrichment lists every kind of value that the loader accepts: a comma in the tag of the
// field must not cut it.
func TestSchemaDescribesTheContextEnrichmentValues(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Properties map[string]struct {
				Description string `json:"description"`
			} `json:"properties"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	description := doc.Defs["Evaluation"].Properties["contextEnrichment"].Description
	kinds := []string{"strings", "integers", "finite numbers", "booleans", "lists", "mappings with string keys"}

	for _, kind := range kinds {
		assert.Contains(t, description, kind)
	}
}

func TestSchemaShape(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Properties map[string]jsontext.Value `json:"properties"`
			Required   []string                  `json:"required"`
			OneOf      []jsontext.Value          `json:"oneOf"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	tests := []struct {
		name         string
		def          string
		wantProperty string
		wantRequired []string
		wantOneOf    int
	}{
		{name: "root has the version key", def: "Config", wantProperty: "version", wantRequired: []string{"version"}},
		{name: "connection is a union", def: "Connection", wantOneOf: 17},
		{
			name: "googleStorage member", def: "GoogleStorageConnection", wantProperty: keyCredsJSON,
			wantRequired: []string{typeKey, "bucket"},
		},
		{
			name: "azureBlobStorage member", def: "AzureBlobStorageConnection", wantProperty: tcAccountkey,
			wantRequired: []string{typeKey, "accountName", "container"},
		},
		{
			name: "github member", def: "GitHubConnection", wantProperty: "githubToken",
			wantRequired: []string{typeKey, slugKey},
		},
		{
			name: "gitlab member", def: "GitLabConnection", wantProperty: "gitlabToken",
			wantRequired: []string{typeKey, slugKey},
		},
		{
			name: "bitbucket member", def: "BitbucketConnection", wantProperty: "bitbucketToken",
			wantRequired: []string{typeKey, slugKey},
		},
		{name: "s3 member", def: "S3Connection", wantProperty: tcBucket, wantRequired: []string{typeKey, regionKey}},
		{
			name: "dynamodb member", def: "DynamoDBConnection", wantProperty: regionKey,
			wantRequired: []string{typeKey, regionKey},
		},
		{name: "secret reference", def: "Secret", wantProperty: "fromEnv"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			def, ok := doc.Defs[tcase.def]
			require.True(t, ok)

			if tcase.wantProperty != "" {
				assert.Contains(t, def.Properties, tcase.wantProperty)
			}

			assert.Len(t, def.OneOf, tcase.wantOneOf)
			assert.Equal(t, tcase.wantRequired, def.Required)
		})
	}
}

func TestExampleFileValidatesAgainstTheSchema(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	example, err := os.ReadFile("testdata/bootstrap.yaml")
	require.NoError(t, err)

	var value any

	require.NoError(t, yaml.Unmarshal(example, &value))

	assert.Empty(t, checker.check("", root, value))
}

func TestSchemaRejectsWhatTheLoaderRejects(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	tests := []struct {
		name string
		doc  string
		want string
	}{
		{name: "unknown key", doc: "version: 2\nbogus: 1\n", want: ".bogus: not allowed"},
		{name: "version 1", doc: "version: 1\n", want: ".version: not in the enum"},
		{
			name: "role",
			doc:  "version: 2\nserver: {listeners: [{name: a, role: admin}]}\n",
			want: ".role: not in the enum",
		},
		{
			name: "protocol",
			doc:  "version: 2\nserver: {listeners: [{name: a, protocols: [spdy]}]}\n",
			want: "protocols[0]: not in the enum",
		},
		{
			name: "log level",
			doc:  "version: 2\nobservability: {logging: {level: loud}}\n",
			want: ".level: not in the enum",
		},
		{
			name: "jitter above one",
			doc:  oneConn + "flagSets: {jitter: 2, sources: [{connection: a}]}\n",
			want: ".jitter: at or above the exclusive maximum",
		},
		{
			name: "attempts",
			doc:  "version: 2\nconnections: {a: {type: s3, region: r, retry: {maxAttempts: 0}}}\n",
			want: ".maxAttempts: below the minimum",
		},
		{
			name: "checksum",
			doc:  "version: 2\nconnections: {a: {type: s3, region: r, requestChecksumCalculation: never}}\n",
			want: "not in the enum",
		},
		{
			name: "connection type",
			doc:  "version: 2\nconnections: {a: {type: nonsense}}\n",
			want: "matches 0 of the oneOf",
		},
		{name: "reserved name", doc: "version: 2\nconnections: {default: {type: s3, region: r}}\n", want: "{default}"},
		{name: "bad name", doc: "version: 2\nconnections: {Bad: {type: s3, region: r}}\n", want: "{Bad}"},
		{name: "exporter kind", doc: "version: 2\nexporters: {a: {kind: pigeon}}\n", want: ".kind: not in the enum"},
		{
			name: "exporter format",
			doc:  "version: 2\nexporters: {a: {kind: log, format: xml}}\n",
			want: ".format: not in the enum",
		},
		{
			name: "webhook exporter needs a URL",
			doc:  "version: 2\nexporters: {a: {kind: webhook}}\n",
			want: "missing endpointUrl",
		},
		{
			name: "slack notifier needs a URL",
			doc:  "version: 2\nnotifiers: {a: {kind: slack}}\n",
			want: "missing webhookUrl",
		},
		{
			name: "s3 connection without a region",
			doc:  "version: 2\nconnections: {a: {type: s3}}\n",
			want: "missing region",
		},
		{
			name: "s3 connection with a blank region",
			doc:  "version: 2\nconnections: {a: {type: s3, region: \"  \"}}\n",
			want: ".region: does not match the pattern",
		},
		{
			name: "file connection without a path",
			doc:  "version: 2\nconnections: {a: {type: file}}\n",
			want: "missing path",
		},
		{
			name: "file connection with a blank path",
			doc:  "version: 2\nconnections: {a: {type: file, path: \" \"}}\n",
			want: ".path: does not match the pattern",
		},
		{
			name: "mongodb TLS version",
			doc:  "version: 2\nconnections: {a: {type: mongodb, database: d, uri: {fromEnv: U}, tls: {minVersion: \"1.1\"}}}\n",
			want: ".minVersion: not in the enum",
		},
		{
			name: "static credentials",
			doc:  "version: 2\nconnections: {a: {type: s3, region: r, credentials: {type: static}}}\n",
			want: "missing accessKeyId",
		},
		{
			name: "secret with two references",
			doc:  "version: 2\nauth: {adminKeys: [{fromEnv: A, fromFile: B}]}\n",
			want: "adminKeys[0]: matches 0",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			var value any

			require.NoError(t, yaml.Unmarshal([]byte(tcase.doc), &value))
			assert.Contains(t, strings.Join(checker.check("", root, value), "\n"), tcase.want)
		})
	}
}

// A mongodb connection takes the TLS versions of an http connection, and the schema and the loader agree on them.
func TestSchemaAcceptsMongoDBTLSVersions(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	for _, version := range []string{"", bootstrap.TLSVersion12, bootstrap.TLSVersion13} {
		t.Run("version "+version, func(t *testing.T) {
			t.Parallel()

			file := "version: 2\nconnections: {a: {type: mongodb, database: d, uri: {fromEnv: U}, tls: {minVersion: \"" +
				version + "\"}}}\n"

			var value any

			require.NoError(t, yaml.Unmarshal([]byte(file), &value))
			assert.Empty(t, checker.check("", root, value))

			_, parseErr := bootstrap.Parse([]byte(file), nil, options(envMap{}, nil, false))
			require.NoError(t, parseErr)
		})
	}
}

func TestSchemaAcceptsFilesThatRelyOnOverrides(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	// the listener address from SEMAPHORE_LISTEN
	file := "version: 2\nconnections: {control: {type: s3, region: r, bucket: b}}\n" +
		"flagSets: {sources: [{connection: control}]}\n" +
		"server: {listeners: [{name: api}]}\n"

	var value any

	require.NoError(t, yaml.Unmarshal([]byte(file), &value))
	assert.Empty(t, checker.check("", root, value))

	env := envMap{bootstrap.EnvListen: ":8080"}
	_, err = bootstrap.Parse([]byte(file), nil, options(env, nil, false))
	require.NoError(t, err)
}

func TestSchemaDefaults(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Properties map[string]struct {
				Default any `json:"default"`
			} `json:"properties"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	tests := []struct {
		want     any
		def      string
		property string
	}{
		{def: "FlagSets", property: "jitter", want: 0.1},
		{def: defFlagSets, property: "maxObjects", want: float64(20000)},
		{def: defFlagSets, property: "pollInterval", want: tc60S},
		{def: "Retry", property: "maxAttempts", want: float64(3)},
		{def: "Timeouts", property: "connect", want: "10s"},
		{def: "Logging", property: "level", want: "info"},
		{def: "Server", property: "unixSocketMode", want: "0660"},
		{def: "Metrics", property: "enabled", want: true},
		{def: "Credentials", property: typeKey, want: "chain"},
	}

	for _, tcase := range tests {
		t.Run(tcase.def+"."+tcase.property, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, doc.Defs[tcase.def].Properties[tcase.property].Default)
		})
	}
}

func TestSchemaDurationPattern(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Pattern string `json:"pattern"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	// the pattern is written with a lookahead for "at least one non-zero digit", which the regexp package does
	// not run: split it into the lookahead and the rest
	pattern := doc.Defs["Duration"].Pattern
	require.Contains(t, pattern, "(?=.*[1-9])")

	rest := regexp.MustCompile(strings.Replace(pattern, "(?=.*[1-9])", "", 1))
	nonZero := regexp.MustCompile("[1-9]")

	tests := []struct {
		value      string
		wantAccept bool
	}{
		{tc60S, true},
		{"1m30s", true},
		{"1.5s", true},
		{".5s", true},
		{"1h0m", true},
		{"0s10s", true},
		{"+5s", true},
		{"0s", false},
		{"0.0s", false},
		{"00s", false},
		{"-5s", false},
		{"5", false},
		{"", false},
		{"10x", false},
		{"1d", false},
	}

	for _, tcase := range tests {
		t.Run(tcase.value, func(t *testing.T) {
			t.Parallel()

			inSchema := rest.MatchString(tcase.value) && nonZero.MatchString(tcase.value)

			doc := oneConn + "flagSets:\n  sources: [{connection: a}]\n  pollInterval: \"" + tcase.value + "\"\n"
			_, parseErr := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{SkipRelayChecks: true})

			assert.Equal(t, tcase.wantAccept, inSchema, "the schema pattern")
			assert.Equal(t, tcase.wantAccept, parseErr == nil, "the loader (the minimum of the relay is not checked)")
		})
	}
}

// The size pattern of the schema and the loader agree on what a size is.
func TestSchemaByteSizePattern(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Pattern string `json:"pattern"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	pattern := regexp.MustCompile(doc.Defs["ByteSize"].Pattern)

	tests := []struct {
		value      string
		wantAccept bool
	}{
		{"1MiB", true},
		{"64KiB", true},
		{"1500B", true},
		{"1.5MiB", true},
		{"1 MiB", true},
		{"2MB", true},
		{"3GiB", true},
		{"1TiB", true},
		{"0B", true},
		{"0", true},
		{"100", true},
		{
			"0.5B",
			false,
		},
		{"0.5", false},
		{"1.5B", false},
		{"-1MiB", false},
		{"lots", false},
		{"", false},
		{"MiB", false},
		{"1XiB", false},
	}

	for _, tcase := range tests {
		t.Run(tcase.value, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nserver:\n  validateFlags: {maxJsonBodySize: \"" + tcase.value + "\"}\n"
			_, parseErr := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

			assert.Equal(t, tcase.wantAccept, pattern.MatchString(tcase.value), "the schema pattern")
			assert.Equal(t, tcase.wantAccept, parseErr == nil, "the loader (the minimum of the relay is not checked)")
		})
	}
}

// What the loader refuses and the pattern of the schema can not say: a value that is not zero but rounds to zero
// bytes. A regular expression can not do the arithmetic, the description of the schema says that the value is at
// least one byte or exactly zero. The pattern accepts these, the loader does not.
func TestSchemaByteSizeKnownLimitations(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Pattern     string `json:"pattern"`
			Description string `json:"description"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	pattern := regexp.MustCompile(doc.Defs["ByteSize"].Pattern)

	assert.Contains(t, doc.Defs["ByteSize"].Description, "at least one byte; exactly zero is allowed only where")

	for _, value := range []string{"0.0001KiB", "0.0000001MiB"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nserver:\n  validateFlags: {maxJsonBodySize: \"" + value + "\"}\n"
			_, parseErr := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

			assert.True(t, pattern.MatchString(value), "the schema pattern accepts it")
			require.Error(t, parseErr, "the loader refuses it")
			assert.Contains(t, parseErr.Error(), "the size is below one byte")
		})
	}
}

// emptyValueCases is the one list of the enumerated settings: it is the source of the paired loader and schema
// cases, and of the completeness guard below. The defaults are the documented ones, written out here.
func emptyValueCases() []emptyValueCase {
	creds := func(cfg *bootstrap.Config) string { return cfg.Connections["a"].S3.Credentials.Type }

	return []emptyValueCase{
		{
			setting: "Tracing.sampler", wantAccept: true, wantDefault: "",
			doc: "observability: {tracing: {sampler: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Observability.Tracing.Sampler },
		},
		{
			setting: "Listener.role", wantAccept: true, wantDefault: "api",
			doc: "server: {listeners: [{name: api, address: \":1\", role: \"\"}]}",
			got: func(cfg *bootstrap.Config) string { return cfg.Server.Listeners[0].Role },
		},
		{
			setting: "TLS.minVersion", wantAccept: true, wantDefault: bootstrap.TLSVersion12,
			doc: "server: {listeners: [{name: api, address: \":1\", " +
				"tls: {certFile: c, keyFile: k, minVersion: \"\"}}]}",
			got: func(cfg *bootstrap.Config) string { return cfg.Server.Listeners[0].TLS.MinVersion },
		},
		{
			setting: "Logging.level", wantAccept: true, wantDefault: "info",
			doc: "observability: {logging: {level: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Observability.Logging.Level },
		},
		{
			setting: "Logging.format", wantAccept: true, wantDefault: "json",
			doc: "observability: {logging: {format: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Observability.Logging.Format },
		},
		{
			setting: "Credentials.type", wantAccept: true, wantDefault: "chain",
			doc: "connections: {a: {type: s3, region: r, credentials: {type: \"\"}}}", got: creds,
		},
		{
			setting: "S3Connection.requestChecksumCalculation", wantAccept: true, wantDefault: "whenSupported",
			doc: "connections: {a: {type: s3, region: r, requestChecksumCalculation: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Connections["a"].S3.RequestChecksumCalculation },
		},
		{
			setting: "S3Connection.responseChecksumValidation", wantAccept: true, wantDefault: "whenSupported",
			doc: "connections: {a: {type: s3, region: r, responseChecksumValidation: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Connections["a"].S3.ResponseChecksumValidation },
		},
		{
			setting: "Exporter.overflowPolicy", wantAccept: true, wantDefault: bootstrap.OverflowDropNewest,
			doc: "exporters: {a: {kind: file, outputDir: /tmp, overflowPolicy: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].OverflowPolicy },
		},
		{
			setting: "ExporterRetry.onExhausted", wantAccept: true, wantDefault: bootstrap.RetryKeep,
			doc: "exporters: {a: {kind: file, outputDir: /tmp, retry: {onExhausted: \"\"}}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Retry.OnExhausted },
		},
		{
			setting: "Exporter.format", wantAccept: true, wantDefault: "json",
			doc: "exporters: {a: {kind: file, outputDir: /tmp, format: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Format },
		},
		{
			setting: "KafkaSASL.mechanism", wantAccept: true, wantDefault: "",
			doc: kafkaDoc("net: {sasl: {mechanism: \"\"}}"),
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Kafka.Net.SASL.Mechanism },
		},
		{
			setting: "KafkaGSSAPI.authType", wantAccept: true, wantDefault: "",
			doc: kafkaDoc("net: {sasl: {gssapi: {authType: \"\"}}}"),
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Kafka.Net.SASL.GSSAPI.AuthType },
		},
		{
			setting: "KafkaProducer.requiredAcks", wantAccept: true, wantDefault: "",
			doc: kafkaDoc("producer: {requiredAcks: \"\"}"),
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Kafka.Producer.RequiredAcks },
		},
		{
			setting: "KafkaProducer.compression", wantAccept: true, wantDefault: "",
			doc: kafkaDoc("producer: {compression: \"\"}"),
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Kafka.Producer.Compression },
		},
		{
			setting: "KafkaProducer.partitioner", wantAccept: true, wantDefault: "",
			doc: kafkaDoc("producer: {partitioner: \"\"}"),
			got: func(cfg *bootstrap.Config) string { return cfg.Exporters["a"].Kafka.Producer.Partitioner },
		},
		{setting: "S3Connection.type", doc: "connections: {a: {type: \"\"}}"},
		{setting: "KinesisConnection.type", doc: "connections: {a: {type: \"\", stream: s}}"},
		{setting: "SQSConnection.type", doc: "connections: {a: {type: \"\", queueUrl: \"https://q.example/q\"}}"},
		{setting: "RedshiftConnection.type", doc: "connections: {a: {type: \"\", region: us-east-1}}"},
		{setting: "DynamoDBConnection.type", doc: "connections: {a: {type: \"\", region: us-east-1}}"},
		{setting: "FileConnection.type", doc: "connections: {a: {type: \"\", path: /srv/control}}"},
		{setting: "HTTPConnection.type", doc: "connections: {a: {type: \"\", url: \"https://h.example/c\"}}"},
		{setting: "GitHubConnection.type", doc: "connections: {a: {type: \"\", repositorySlug: acme/flags}}"},
		{setting: "GitLabConnection.type", doc: "connections: {a: {type: \"\", repositorySlug: acme/flags}}"},
		{
			setting: "BitbucketConnection.type",
			doc:     "connections: {a: {type: \"\", repositorySlug: acme/flags, branch: dev}}",
		},
		{
			setting: "HTTPTLS.minVersion", wantAccept: true, wantDefault: "1.2",
			doc: "connections: {a: {type: http, url: \"https://h.example/c\", tls: {minVersion: \"\"}}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Connections["a"].HTTP.TLS.MinVersion },
		},
		{
			setting: "MongoDBTLS.minVersion", wantAccept: true, wantDefault: "1.2",
			doc: "connections: {a: {type: mongodb, database: d, uri: {fromEnv: U}, tls: {minVersion: \"\"}}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Connections["a"].Cloud.MongoDB().TLS.MinVersion },
		},
		{setting: "GoogleStorageConnection.type", doc: "connections: {a: {type: \"\", bucket: b}}"},
		{
			setting: "AzureBlobStorageConnection.type",
			doc:     "connections: {a: {type: \"\", accountName: a, container: c}}",
		},
		{
			setting: "KubernetesConfigMapConnection.type",
			doc:     "connections: {a: {type: \"\", namespace: ns, configMap: flags}}",
		},
		{
			setting: "MongoDBConnection.type",
			doc:     "connections: {a: {type: \"\", database: flags, uri: {fromEnv: MONGO_URI}}}",
		},
		{
			setting: "PostgreSQLConnection.type",
			doc:     "connections: {a: {type: \"\", uri: {fromEnv: PG_URI}}}",
		},
		{setting: "RedisConnection.type", doc: "connections: {a: {type: \"\", addresses: [\"h:1\"]}}"},
		{setting: "ValkeyConnection.type", doc: "connections: {a: {type: \"\", addresses: [\"h:1\"]}}"},
		{
			setting: "ValkeyConnection.pipelining", wantAccept: true, wantDefault: "auto",
			doc: "connections: {a: {type: valkey, addresses: [\"h:1\"], pipelining: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Connections["a"].Valkey.Pipelining },
		},
		{
			setting: "ValkeyConnection.startup", wantAccept: true, wantDefault: "",
			doc: "connections: {a: {type: valkey, addresses: [\"h:1\"], startup: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return string(cfg.Connections["a"].Valkey.Startup) },
		},
		{
			setting: "RedisConnection.startup", wantAccept: true, wantDefault: "",
			doc: "connections: {a: {type: redis, addresses: [\"h:1\"], startup: \"\"}}",
			got: func(cfg *bootstrap.Config) string { return string(cfg.Connections["a"].Redis.Startup) },
		},
		{
			setting: "SegmentTuning.normalize", wantAccept: true, wantDefault: "none",
			doc: "segments: {resolver: {default: {normalize: \"\"}}}",
			got: func(cfg *bootstrap.Config) string { return cfg.Segments.Resolver.Default.Normalize },
		},
		{setting: "Config.version", doc: "version: \"\""},
		{setting: "Exporter.kind", doc: "exporters: {a: {kind: \"\"}}"},
		{setting: "Notifier.kind", doc: "notifiers: {a: {kind: \"\"}}"},
		{
			setting: "Listener.protocols[]",
			doc:     "server: {listeners: [{name: api, address: \":1\", protocols: [\"\"]}]}",
		},
	}
}

// kafkaDoc is a document with a kafka exporter and the given extra settings of its kafka block.
func kafkaDoc(extra string) string {
	return "exporters: {a: {kind: kafka, kafka: {topic: t, addresses: [\"h:1\"], " + extra + "}}}"
}

func TestEmptyEnumValues(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	for _, tcase := range emptyValueCases() {
		t.Run(tcase.setting, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\n" + tcase.doc + "\n"
			if strings.HasPrefix(tcase.doc, "version:") {
				doc = tcase.doc + "\n"
			}

			var value any

			require.NoError(t, yaml.Unmarshal([]byte(doc), &value))

			cfg, parseErr := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

			assert.Equal(t, tcase.wantAccept, parseErr == nil, "the loader: %v", parseErr)
			assert.Equal(t, tcase.wantAccept, len(checker.check("", root, value)) == 0, "the schema")

			if tcase.wantAccept {
				require.NoError(t, parseErr)
				assert.Equal(t, tcase.wantDefault, tcase.got(cfg), "the effective default")
			}
		})
	}
}

// TestEveryEnumSettingHasAnEmptyValueCase finds every enumerated property of the schema and checks that the list
// of cases covers it: a property whose enum accepts the empty string needs an accepted case, and any other
// needs a rejected one.
func TestEveryEnumSettingHasAnEmptyValueCase(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs map[string]struct {
			Properties map[string]struct {
				Items struct {
					Enum []any `json:"enum"`
				} `json:"items"`
				Enum []any `json:"enum"`
			} `json:"properties"`
		} `json:"$defs"`
	}

	require.NoError(t, json.Unmarshal(raw, &doc, jsonkit.Lenient()))

	acceptsEmpty, rejectsEmpty := map[string]bool{}, map[string]bool{}

	for def, body := range doc.Defs {
		for property, schema := range body.Properties {
			// the enum of a property, or the enum of the items of a list: "[]" marks the second
			for suffix, enum := range map[string][]any{"": schema.Enum, "[]": schema.Items.Enum} {
				if len(enum) == 0 {
					continue
				}

				key := fmt.Sprintf("%s.%s%s", def, property, suffix)
				if slices.Contains(enum, any("")) {
					acceptsEmpty[key] = true
				} else {
					rejectsEmpty[key] = true
				}
			}
		}
	}

	wantAccept, wantReject := map[string]bool{}, map[string]bool{}

	for _, tcase := range emptyValueCases() {
		if tcase.wantAccept {
			wantAccept[tcase.setting] = true
		} else {
			wantReject[tcase.setting] = true
		}
	}

	assert.ElementsMatch(t, slices.Sorted(maps.Keys(wantAccept)), slices.Sorted(maps.Keys(acceptsEmpty)))
	assert.ElementsMatch(t, slices.Sorted(maps.Keys(wantReject)), slices.Sorted(maps.Keys(rejectsEmpty)))
}

func keyCases(t *testing.T, typ reflect.Type) []keyCase {
	t.Helper()

	samples := map[string]string{
		keyFormat: "csv", "queueUrl": "https://q.example/q", tcKafka: "{topic: t, addresses: [\"h:1\"]}",
		tcMeta: "{a: b}", tcHeaders: "{A: {fromEnv: X}}", "maxEventInMemory": "5", "flushInterval": "10s",
		keyAutoMigrate: "true", endpointURLKey: envRef, tcSecret(): envRef, webhookURLKey: envRef,
		tcGooglecredentials: envRef, tcAccountkey: envRef, tcAccesskeyid: envRef,
		tcSecretaccesskey(): envRef, tcSessiontoken(): envRef, tcExternalid: envRef,
		tcTablename: "tbl", "maxBytes": "1MiB", "blockTimeout": "50ms", "drainTimeout": "5s",
		"retry": "{maxAttempts: 2}", "overflowPolicy": "block",
	}

	var out []keyCase

	for field := range typ.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name == "" || name == "-" {
			continue
		}

		sample, found := samples[name]
		if !found {
			sample = "x"
		}

		entry := keyCase{name: name, value: sample}

		switch {
		case field.Type.Kind() == reflect.String:
			entry.empty, entry.hasEmp = `""`, true
		case field.Type == reflect.TypeFor[bootstrap.Secret]():
			entry.empty, entry.hasEmp = `""`, true
		case field.Type.Kind() == reflect.Map:
			entry.empty, entry.hasEmp = "{}", true
		}

		out = append(out, entry)
	}

	return out
}

// verdicts parses the document with the loader and checks it against the schema.
func verdicts(t *testing.T, checker *schemaChecker, root schemaObject, doc string) (bool, bool) {
	t.Helper()

	var value any

	require.NoError(t, yaml.Unmarshal([]byte(doc), &value))

	_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

	return err == nil, len(checker.check("", root, value)) == 0
}

// secretFields are the settings that are secrets: an empty value is not accepted for them.
func secretFields() []string {
	return []string{
		endpointURLKey,
		tcSecret(),
		webhookURLKey,
		tcGooglecredentials,
		tcAccountkey,
		tcAccesskeyid,
		tcSecretaccesskey(),
		tcSessiontoken(),
		tcExternalid,
	}
}

// checkKeys writes every key of the universe, with a value and with an empty value, and asserts the verdict of
// the loader and of the schema against the documented rule: a key is accepted when it is allowed, and an empty
// value only when it is not a secret.
// documentedKeys splits the keys of the struct by the documented lists: the allowed ones that the loop must write
// as accepted, the others that it must write as rejected, and the names of all of them.
func documentedKeys(universe []keyCase, spec keysSpec) ([]string, []string, []string) {
	var accepted, rejected []string

	names := make([]string, 0, len(universe))

	for _, key := range universe {
		names = append(names, key.name)

		switch {
		case slices.Contains(spec.skip, key.name):
		case slices.Contains(spec.allowed, key.name):
			accepted = append(accepted, key.name)
		default:
			rejected = append(rejected, key.name)
		}
	}

	return accepted, rejected, names
}

// skippedNotInUniverse counts the skipped names that are not keys of the struct (for example a key of the base
// that the struct does not have).
func skippedNotInUniverse(universe []keyCase, spec keysSpec) int {
	count := 0

	for _, name := range spec.skip {
		if !slices.ContainsFunc(universe, func(key keyCase) bool { return key.name == name }) {
			count++
		}
	}

	return count
}

func checkKeys(t *testing.T, checker *schemaChecker, root schemaObject, universe []keyCase, spec keysSpec) {
	t.Helper()

	loader, schema := verdicts(t, checker, root, spec.build(""))
	require.True(t, loader && schema, "the base document is valid for both")

	wantAccepted, wantRejected, names := documentedKeys(universe, spec)

	for _, name := range spec.allowed {
		require.Contains(t, names, name, "an allowed key of the list is a key of the struct")
	}

	var acceptedValues, rejectedValues []string

	for _, key := range universe {
		if slices.Contains(spec.skip, key.name) {
			continue
		}

		allowed := slices.Contains(spec.allowed, key.name)
		wantEmpty := allowed && !slices.Contains(secretFields(), key.name)

		for _, variant := range []struct {
			value   string
			want    bool
			isEmpty bool
		}{{key.value, allowed, false}, {key.empty, wantEmpty, true}} {
			if variant.value == "" {
				continue
			}

			doc := spec.build(key.name + ": " + variant.value)
			gotLoader, gotSchema := verdicts(t, checker, root, doc)

			assert.Equal(t, variant.want, gotLoader, "the loader on:\n%s", doc)
			assert.Equal(t, variant.want, gotSchema, "the schema on:\n%s", doc)

			switch {
			case variant.isEmpty:
			case variant.want:
				acceptedValues = append(acceptedValues, key.name)
			default:
				rejectedValues = append(rejectedValues, key.name)
			}
		}
	}

	// every allowed key was written as accepted and every other key as rejected, and none was left out
	assert.ElementsMatch(t, wantAccepted, acceptedValues, "the allowed keys that were tested")
	assert.ElementsMatch(t, wantRejected, rejectedValues, "the disallowed keys that were tested")

	assert.Len(t, universe, len(spec.skip)-skippedNotInUniverse(universe, spec)+len(acceptedValues)+len(rejectedValues),
		"no key of the struct was left out")
}

func TestKeysOfEveryExporterKind(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	common := []string{
		tcKind, tcMeta, "flushInterval", "maxEventInMemory", "eventType", "overflowPolicy", "blockTimeout", "maxBytes",
		"drainTimeout", "retry",
	}
	formats := []string{"filename", "csvTemplate", "format", "parquetCompressionCodec"}

	tests := []struct {
		kind    string
		base    string
		allowed []string
	}{
		{bootstrap.ExporterFile, "outputDir: /tmp", append([]string{"outputDir"}, formats...)},
		{bootstrap.ExporterWebhook, "endpointUrl: {fromEnv: U}", []string{endpointURLKey, tcSecret(), tcHeaders}},
		{bootstrap.ExporterLog, "logFormat: x", []string{"logFormat"}},
		{bootstrap.ExporterS3, "connection: s", append([]string{tcConnection, tcPath}, formats...)},
		{bootstrap.ExporterKinesis, "connection: ks", []string{tcConnection, "streamArn", "streamName", keyFormat}},
		{
			bootstrap.ExporterGoogleStorage,
			"bucket: b",
			append([]string{tcBucket, tcGooglecredentials, tcPath}, formats...),
		},
		{bootstrap.ExporterSQS, "connection: qq", []string{tcConnection, "queueUrl", keyFormat}},
		{bootstrap.ExporterKafka, "kafka: {topic: t, addresses: [\"h:1\"]}", []string{tcKafka, keyFormat}},
		{bootstrap.ExporterPubSub, "projectId: p\n    topic: t", []string{"projectId", "topic", tcGooglecredentials}},
		{
			bootstrap.ExporterBigQuery,
			"projectId: p\n    datasetId: d",
			[]string{"projectId", "datasetId", tcTablename, tcGooglecredentials, keyAutoMigrate},
		},
		{
			bootstrap.ExporterRedshift, "connection: w\n    database: d\n    clusterIdentifier: c",
			[]string{tcConnection, "database", "clusterIdentifier", "dbUser", "secretArn", tcTablename, keyAutoMigrate},
		},
		{
			bootstrap.ExporterAzure,
			"container: c\n    accountName: a",
			append([]string{"container", "accountName", tcAccountkey, tcPath}, formats...),
		},
		{bootstrap.ExporterOTel, "tracerName: t", []string{"tracerName"}},
	}

	universe := keyCases(t, reflect.TypeFor[bootstrap.Exporter]())

	for _, tcase := range tests {
		t.Run(tcase.kind, func(t *testing.T) {
			t.Parallel()

			prefix := kindConns + "exporters:\n  e:\n    kind: " + tcase.kind + "\n    " + tcase.base + "\n"

			// the Redshift cluster and workgroup exclusion is a loader rule that the schema does not have
			skip := []string{tcKind, "workgroupName"}

			for _, line := range strings.FieldsFunc(tcase.base, func(r rune) bool { return r == '\n' }) {
				name, _, _ := strings.Cut(strings.TrimSpace(line), ":")
				skip = append(skip, name)
			}

			checkKeys(t, checker, root, universe, keysSpec{
				build: func(extra string) string {
					if extra == "" {
						return prefix
					}

					return prefix + "    " + extra + "\n"
				},
				skip:    skip,
				allowed: append(slices.Clone(common), tcase.allowed...),
			})
		})
	}
}

func TestKeysOfEveryNotifierKind(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	tests := []struct {
		kind     string
		required string
		allowed  []string
	}{
		{bootstrap.NotifierSlack, webhookURLKey, []string{webhookURLKey}},
		{bootstrap.NotifierMicrosoftTeams, webhookURLKey, []string{webhookURLKey}},
		{bootstrap.NotifierDiscord, webhookURLKey, []string{webhookURLKey}},
		{bootstrap.NotifierWebhook, endpointURLKey, []string{endpointURLKey, tcSecret(), tcHeaders}},
	}

	universe := keyCases(t, reflect.TypeFor[bootstrap.Notifier]())

	for _, tcase := range tests {
		t.Run(tcase.kind, func(t *testing.T) {
			t.Parallel()

			prefix := "version: 2\nnotifiers:\n  n:\n    kind: " + tcase.kind + "\n    " + tcase.required + ": {fromEnv: U}\n"

			checkKeys(t, checker, root, universe, keysSpec{
				build: func(extra string) string {
					if extra == "" {
						return prefix
					}

					return prefix + "    " + extra + "\n"
				},
				skip:    []string{tcKind, tcase.required},
				allowed: append([]string{tcKind, tcMeta}, tcase.allowed...),
			})
		})
	}
}

func TestKeysOfEveryCredentialsType(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	// typeLine is what is written for the type (nothing when it is absent), base the keys that make it valid
	tests := []struct {
		name     string
		typeLine string
		base     string
		skip     []string
		allowed  []string
	}{
		{"absent", "", "", nil, nil},
		{"empty", `type: ""`, "", nil, nil},
		{bootstrap.CredentialsChain, "type: chain", "", nil, nil},
		{
			bootstrap.CredentialsStatic, "type: static", "accessKeyId: {fromEnv: A}, secretAccessKey: {fromEnv: B}",
			[]string{tcAccesskeyid, tcSecretaccesskey()},
			[]string{tcAccesskeyid, tcSecretaccesskey(), tcSessiontoken()},
		},
		{
			bootstrap.CredentialsAssumeRole, "type: assumeRole", "roleArn: arn",
			[]string{tcRolearn},
			[]string{tcRolearn, "sessionName", tcExternalid},
		},
		{
			bootstrap.CredentialsWebIdentity, "type: webIdentity", "roleArn: arn, tokenFile: /t",
			[]string{tcRolearn, "tokenFile"},
			[]string{tcRolearn, "tokenFile", "sessionName"},
		},
	}

	universe := keyCases(t, reflect.TypeFor[bootstrap.Credentials]())

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			entries := slices.DeleteFunc(
				[]string{tcase.typeLine, tcase.base},
				func(entry string) bool { return entry == "" },
			)

			checkKeys(t, checker, root, universe, keysSpec{
				build: func(extra string) string {
					all := slices.Clone(entries)
					if extra != "" {
						all = append(all, extra)
					}

					return "version: 2\nconnections:\n  a: {type: s3, region: r, credentials: {" + strings.Join(
						all,
						", ",
					) + "}}\n"
				},
				skip:    append([]string{"type"}, tcase.skip...),
				allowed: tcase.allowed,
			})
		})
	}
}

// TestRedshiftExclusions covers the rules that tie the keys of the redshift exporter together. The expected
// verdict is written out from the documentation: exactly one of clusterIdentifier and workgroupName, dbUser not
// with workgroupName, dbUser not with secretArn, and an empty value is the same as an absent key.
func TestRedshiftExclusions(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	tests := []struct {
		name       string
		keys       string
		wantAccept bool
	}{
		{"cluster only", "clusterIdentifier: c", true},
		{"workgroup only", "workgroupName: g", true},
		{"both", "clusterIdentifier: c\n    workgroupName: g", false},
		{"neither", "tableName: t", false},
		{"empty cluster and a workgroup", "clusterIdentifier: \"\"\n    workgroupName: g", true},
		{"a cluster and an empty workgroup", "clusterIdentifier: c\n    workgroupName: \"\"", true},
		{"both empty", "clusterIdentifier: \"\"\n    workgroupName: \"\"", false},
		{"cluster with a user", "clusterIdentifier: c\n    dbUser: u", true},
		{"workgroup with a user", "workgroupName: g\n    dbUser: u", false},
		{"workgroup with an empty user", "workgroupName: g\n    dbUser: \"\"", true},
		{"user and secret ARN", "clusterIdentifier: c\n    dbUser: u\n    secretArn: a", false},
		{"secret ARN with a workgroup", "workgroupName: g\n    secretArn: a", true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := kindConns + "exporters:\n  e:\n    kind: redshift\n    connection: w\n    database: d\n    " +
				tcase.keys + "\n"

			loader, schema := verdicts(t, checker, root, doc)
			assert.Equal(t, tcase.wantAccept, loader, "the loader on:\n%s", doc)
			assert.Equal(t, tcase.wantAccept, schema, "the schema on:\n%s", doc)
		})
	}
}

func newSchemaChecker(raw []byte) (*schemaChecker, schemaObject, error) {
	var doc schemaObject

	err := json.Unmarshal(raw, &doc, jsonkit.Lenient())
	if err != nil {
		return nil, nil, fmt.Errorf("decode schema: %w", err)
	}

	//nolint:errcheck // optional type assertion in test fake or helper
	defs, _ := doc["$defs"].(schemaObject)

	return &schemaChecker{defs: defs}, doc, nil
}

func (c *schemaChecker) resolve(schema schemaObject) schemaObject {
	ref, found := schema["$ref"].(string)
	if !found {
		return schema
	}

	//nolint:errcheck // optional type assertion in test fake or helper
	target, _ := c.defs[strings.TrimPrefix(ref, "#/$defs/")].(schemaObject)

	merged := schemaObject{}
	maps.Copy(merged, target)

	for key, value := range schema {
		if key != "$ref" {
			merged[key] = value
		}
	}

	return merged
}

// check returns the violations of the value against the schema.
func (c *schemaChecker) check(path string, schema schemaObject, value any) []string {
	schema = c.resolve(schema)

	rules := []func(string, schemaObject, any) []string{
		checkType, checkValue, c.checkNot, c.checkAllOf, c.checkAnyOf, c.checkOneOf, c.checkObject, c.checkItems,
	}

	out := make([]string, 0, len(rules))

	for _, rule := range rules {
		out = append(out, rule(path, schema, value)...)
	}

	return out
}

func (c *schemaChecker) checkNot(path string, schema schemaObject, value any) []string {
	not, found := schema["not"].(schemaObject)
	if found && len(c.check(path, not, value)) == 0 {
		return []string{path + ": matches the not schema"}
	}

	return nil
}

func (c *schemaChecker) checkAllOf(path string, schema schemaObject, value any) []string {
	var out []string

	//nolint:errcheck // optional type assertion in test fake or helper
	all, _ := schema["allOf"].([]any)
	for _, item := range all {
		//nolint:errcheck // optional type assertion in test fake or helper
		condition, _ := item.(schemaObject)
		ifSchema, hasIf := condition["if"].(schemaObject)
		thenSchema, hasThen := condition["then"].(schemaObject)

		switch {
		case !hasIf:
			// a plain allOf member
			out = append(out, c.check(path, condition, value)...)
		case hasThen && len(c.check(path, ifSchema, value)) == 0:
			out = append(out, c.check(path, thenSchema, value)...)
		}
	}

	return out
}

func (c *schemaChecker) checkAnyOf(path string, schema schemaObject, value any) []string {
	alternatives, found := schema["anyOf"].([]any)
	if !found {
		return nil
	}

	for _, item := range alternatives {
		//nolint:errcheck // optional type assertion in test fake or helper
		alternative, _ := item.(schemaObject)
		if len(c.check(path, alternative, value)) == 0 {
			return nil
		}
	}

	return []string{path + ": matches none of the anyOf alternatives"}
}

func (c *schemaChecker) checkOneOf(path string, schema schemaObject, value any) []string {
	alternatives, found := schema["oneOf"].([]any)
	if !found {
		return nil
	}

	matches := 0

	var nested []string

	for _, item := range alternatives {
		//nolint:errcheck // optional type assertion in test fake or helper
		alternative, _ := item.(schemaObject)

		violations := c.check(path, alternative, value)
		if len(violations) == 0 {
			matches++
		}

		nested = append(nested, violations...)
	}

	switch {
	case matches == 0:
		return append([]string{path + ": matches 0 of the oneOf alternatives"}, nested...)
	case matches > 1:
		return []string{path + ": matches several oneOf alternatives"}
	}

	return nil
}

func (c *schemaChecker) checkItems(path string, schema schemaObject, value any) []string {
	list, isList := value.([]any)
	if !isList {
		return nil
	}

	var out []string

	if minItems, found := schema["minItems"].(float64); found && float64(len(list)) < minItems {
		out = append(out, path+": fewer items than the minimum")
	}

	items, hasItems := schema["items"].(schemaObject)
	if !hasItems {
		return out
	}

	for i, item := range list {
		out = append(out, c.check(fmt.Sprintf("%s[%d]", path, i), items, item)...)

		//nolint:errcheck // optional type assertion in test fake or helper
		if unique, _ := schema["uniqueItems"].(bool); unique && slices.IndexFunc(list, func(other any) bool {
			return reflect.DeepEqual(other, item)
		}) != i {
			out = append(out, fmt.Sprintf("%s[%d]: duplicate item", path, i))
		}
	}

	return out
}

func checkType(path string, schema schemaObject, value any) []string {
	want, found := schema["type"].(string)
	if !found {
		return nil
	}

	got := jsonType(value)
	if got == want || (want == typeNumber && got == typeInteger) {
		return nil
	}

	return []string{fmt.Sprintf("%s: want %s, got %s", path, want, got)}
}

func jsonType(value any) string {
	switch typed := value.(type) {
	case string:
		return "string"
	case bool:
		return "boolean"
	case int:
		return typeInteger
	case float64:
		if typed == float64(int(typed)) {
			return typeInteger
		}

		return typeNumber
	case schemaObject:
		return "object"
	case []any:
		return "array"
	}

	return "other"
}

// checkValue checks enum, const, minimum, maximum and pattern.
func checkValue(path string, schema schemaObject, value any) []string {
	var out []string

	enum, hasEnum := schema["enum"].([]any)
	if hasEnum && !slices.ContainsFunc(enum, func(item any) bool { return sameValue(item, value) }) {
		out = append(out, path+": not in the enum")
	}

	text, isText := value.(string)
	if minLength, found := schema["minLength"].(float64); found && isText && float64(len(text)) < minLength {
		out = append(out, path+": shorter than the minimum length")
	}

	if want, hasConst := schema["const"]; hasConst && !sameValue(want, value) {
		out = append(out, path+": not the const")
	}

	out = append(out, checkRange(path, schema, value)...)

	pattern, hasPattern := schema["pattern"].(string)

	if isText && hasPattern && !strings.Contains(pattern, "(?=") && !regexp.MustCompile(pattern).MatchString(text) {
		out = append(out, path+": does not match the pattern")
	}

	return out
}

func checkRange(path string, schema schemaObject, value any) []string {
	number, isNumber := toFloat(value)
	if !isNumber {
		return nil
	}

	var out []string

	if minimum, found := schema["minimum"].(float64); found && number < minimum {
		out = append(out, path+": below the minimum")
	}

	if maximum, found := schema["maximum"].(float64); found && number > maximum {
		out = append(out, path+": above the maximum")
	}

	if exclusive, found := schema["exclusiveMaximum"].(float64); found && number >= exclusive {
		out = append(out, path+": at or above the exclusive maximum")
	}

	return out
}

func toFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case int:
		return float64(typed), true
	case float64:
		return typed, true
	}

	return 0, false
}

// sameValue compares two decoded values, with the numbers of YAML and of JSON as equal.
func sameValue(left, right any) bool {
	leftNumber, leftIsNumber := toFloat(left)
	rightNumber, rightIsNumber := toFloat(right)

	if leftIsNumber && rightIsNumber {
		return leftNumber == rightNumber
	}

	return reflect.DeepEqual(left, right)
}

func (c *schemaChecker) checkObject(path string, schema schemaObject, value any) []string {
	obj, isObject := value.(schemaObject)
	if !isObject {
		return nil
	}

	var out []string

	//nolint:errcheck // optional type assertion in test fake or helper
	required, _ := schema["required"].([]any)
	for _, item := range required {
		//nolint:errcheck // optional type assertion in test fake or helper
		name, _ := item.(string)
		if _, present := obj[name]; !present {
			out = append(out, path+": missing "+name)
		}
	}

	if names, found := schema["propertyNames"].(schemaObject); found {
		for name := range obj {
			out = append(out, c.check(path+"{"+name+"}", names, name)...)
		}
	}

	out = append(out, checkPropertyCount(path, schema, len(obj))...)

	//nolint:errcheck // optional type assertion in test fake or helper
	props, _ := schema["properties"].(schemaObject)

	for name, item := range obj {
		out = append(out, c.checkProperty(path+"."+name, schema, props[name], item)...)
	}

	return out
}

func checkPropertyCount(path string, schema schemaObject, count int) []string {
	var out []string

	if limit, found := schema["minProperties"].(float64); found && float64(count) < limit {
		out = append(out, path+": too few properties")
	}

	if limit, found := schema["maxProperties"].(float64); found && float64(count) > limit {
		out = append(out, path+": too many properties")
	}

	return out
}

func (c *schemaChecker) checkProperty(path string, schema schemaObject, known, value any) []string {
	if allowed, isBool := known.(bool); isBool && !allowed {
		return []string{path + ": not allowed"}
	}

	if sub, found := known.(schemaObject); found {
		return c.check(path, sub, value)
	}

	if extra, found := schema["additionalProperties"].(schemaObject); found {
		return c.check(path, extra, value)
	}

	if allowed, found := schema["additionalProperties"].(bool); found && !allowed {
		return []string{path + ": not allowed"}
	}

	return nil
}

// The full example of the dynamic segments page is a bootstrap file that loads.
func TestDynamicSegmentsPageExampleLoads(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile("../../../docs/userguide/reference/segments-store-setup.md")
	require.NoError(t, err)

	_, after, found := strings.Cut(string(page), "<!-- full-example -->\n```yaml\n")
	require.True(t, found, "the page has a full-example block")

	block, _, found := strings.Cut(after, "```")
	require.True(t, found)

	cfg, err := bootstrap.Parse([]byte(block), nil, options(envMap{"VALKEY_PASSWORD": "x"}, nil, false))
	require.NoError(t, err)

	conn := cfg.Connections["segments-valkey"]
	require.NotNil(t, conn.Valkey)
	assert.Equal(t, bootstrap.PipeliningAuto, conn.Valkey.Pipelining)
	assert.True(t, conn.Valkey.TLS.Enable)

	assert.Equal(t, bootstrap.Duration(2*time.Second), *cfg.Segments.Resolver.CallTimeout)
	assert.Equal(t, 30*time.Second, cfg.Segments.LRU.TTL.Std())
}
