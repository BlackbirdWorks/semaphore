package bootstrap_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// runRequestLimitDocs parses every document and checks that the connection takes the request limit want.
func runRequestLimitDocs(t *testing.T, docs map[string]string, connName string, want float64) {
	t.Helper()

	for name, doc := range docs {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.InDelta(t, want, cfg.Connections[connName].MaxRequestsPerSecond(), 0)
		})
	}
}

// encodedForms are the JSON, the YAML and the verbose print of the connection of the file, by name, to look for
// a secret in.
func encodedForms(t *testing.T, cfg *bootstrap.Config, connName, kind string) map[string]string {
	t.Helper()

	asJSON, err := jsonv2.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	return map[string]string{
		kind + " as json": string(asJSON), kind + " as yaml": string(asYAML),
		fmtPlus: fmt.Sprintf(fmtPlus, cfg.Connections[connName]),
	}
}

// oneConn is a file with one connection, a, that a source can name.
const pathFlagSetsJitter = "flagSets.jitter"

const oneConn = "version: 2\nconnections: {a: {type: s3, region: r, bucket: b}}\n"

const control = "version: 2\nconnections:\n  control: {type: s3, bucket: acme-control, region: us-east-1}\n"

type parseErrorCase struct {
	wantErr  error
	name     string
	doc      string
	wantPath string
	wantLine int
}

func runParseErrors(t *testing.T, tests []parseErrorCase) {
	t.Helper()

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(tcase.doc), nil, options(nil, nil, false))
			require.ErrorIs(t, err, tcase.wantErr)

			if tcase.wantPath == "" {
				// no path to look for: the error is still a path-addressed error of the library
				assert.NotEmpty(t, pathErrors(err))

				return
			}

			got := findError(t, err, tcase.wantErr, tcase.wantPath)
			assert.Equal(t, tcase.wantLine, got.Line)
			assert.Contains(t, got.Error(), tcase.wantPath)
		})
	}
}

func TestParseErrors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name: "unknown key", doc: "version: 2\nbogus: 1\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "bogus", wantLine: 2,
		},
		{
			name:     "unknown nested key",
			doc:      "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1\", extra: 1}\n",
			wantErr:  bootstrap.ErrUnknownKey,
			wantPath: "server.listeners[0].extra",
			wantLine: 4,
		},
		{
			name: "studio is an unknown key", doc: "version: 2\nstudio:\n  enabled: true\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "studio", wantLine: 2,
		},
		{
			name: "lambda mode is an unknown key", doc: "version: 2\nserver:\n  mode: lambda\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "server.mode", wantLine: 3,
		},
		{
			name: "flagSets is a mapping", doc: "version: 2\nflagSets:\n  - name: a\n",
			wantErr: bootstrap.ErrSyntax, wantPath: "flagSets", wantLine: 3,
		},
		{
			name:    "dangling exporter connection",
			doc:     control + "exporters:\n  e1:\n    kind: s3\n    connection: nope\n",
			wantErr: bootstrap.ErrDanglingReference, wantPath: "exporters.e1.connection", wantLine: 7,
		},
		{
			name:    "exporter connection of the wrong type",
			doc:     control + "exporters:\n  e1:\n    kind: kinesis\n    connection: control\n    streamName: s\n",
			wantErr: bootstrap.ErrWrongConnectionType, wantPath: "exporters.e1.connection", wantLine: 7,
		},
		{
			name:    "duplicate connection name",
			doc:     "version: 2\nconnections:\n  a: {type: s3, region: r}\n  a: {type: s3, region: r}\n",
			wantErr: bootstrap.ErrDuplicateName, wantPath: "connections.a", wantLine: 4,
		},
		{
			name: "duplicate notifier name",
			doc: "version: 2\nnotifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: U}}\n" +
				"  n: {kind: webhook, endpointUrl: {fromEnv: V}}\n",
			wantErr: bootstrap.ErrDuplicateName, wantPath: "notifiers.n", wantLine: 4,
		},
		{
			name: "duplicate listener name",
			doc: "version: 2\nserver:\n  listeners:\n" +
				"    - {name: api, address: \":1\"}\n    - {name: api, address: \":2\"}\n",
			wantErr:  bootstrap.ErrDuplicateName,
			wantPath: "server.listeners[1].name",
			wantLine: 5,
		},
		{
			name: "duplicate listener address",
			doc: "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1\"}\n" +
				"    - {name: ops, address: \":1\", role: ops}\n",
			wantErr:  bootstrap.ErrDuplicateName,
			wantPath: pathListener1Address,
			wantLine: 5,
		},
		{
			name:     "negative duration",
			doc:      oneConn + "flagSets:\n  pollInterval: -5s\n  sources: [{connection: a}]\n",
			wantErr:  bootstrap.ErrInvalidDuration,
			wantPath: "flagSets.pollInterval",
			wantLine: 4,
		},
		{
			name:     "jitter out of range",
			doc:      oneConn + "flagSets:\n  jitter: 2\n  sources: [{connection: a}]\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathFlagSetsJitter,
			wantLine: 4,
		},
		{
			name:    "bad checksum setting",
			doc:     "version: 2\nconnections:\n  a: {type: s3, region: r, requestChecksumCalculation: always}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.a.requestChecksumCalculation", wantLine: 3,
		},
		{
			name:    "bad endpoint",
			doc:     "version: 2\nconnections:\n  a: {type: s3, region: r, endpoint: localhost}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: tcConnectionsAEndpoint, wantLine: 3,
		},
		{
			name:    "uppercase name",
			doc:     "version: 2\nconnections:\n  Control: {type: s3, region: r}\n",
			wantErr: bootstrap.ErrInvalidName, wantPath: "connections.Control", wantLine: 3,
		},
		{
			name:    "name too long",
			doc:     "version: 2\nconnections:\n  a" + strings.Repeat("b", 63) + ": {type: s3, region: r}\n",
			wantErr: bootstrap.ErrInvalidName, wantPath: "connections.a" + strings.Repeat("b", 63), wantLine: 3,
		},
		{
			name:    "reserved name",
			doc:     "version: 2\nconnections:\n  default: {type: s3, region: r}\n",
			wantErr: bootstrap.ErrReservedName, wantPath: "connections.default", wantLine: 3,
		},
		{
			name:    "unsupported connection type",
			doc:     "version: 2\nconnections:\n  cache: {type: postgres}\n",
			wantErr: bootstrap.ErrUnsupportedType, wantPath: pathCacheType, wantLine: 3,
		},
		{
			name:    "unknown connection type",
			doc:     "version: 2\nconnections:\n  cache: {type: nonsense}\n",
			wantErr: bootstrap.ErrUnknownType, wantPath: pathCacheType, wantLine: 3,
		},
		{
			name:    "missing connection type",
			doc:     "version: 2\nconnections:\n  cache: {bucket: b}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: pathCacheType, wantLine: 3,
		},
		{
			name:    "key of another connection type",
			doc:     "version: 2\nconnections:\n  q: {type: sqs, bucket: b}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.q.bucket", wantLine: 3,
		},
	})
}

func TestParseErrorsSecrets(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name: "inline secret",
			doc: "version: 2\nconnections:\n  a:\n    type: s3\n    region: r\n" +
				"    credentials: {type: static, accessKeyId: AKIA, secretAccessKey: {fromEnv: S}}\n",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: "connections.a.credentials.accessKeyId",
			wantLine: 6,
		},
		{
			name: "secret with two references",
			doc: "version: 2\nconnections:\n  a:\n    type: s3\n    region: r\n" +
				"    credentials: {type: static, accessKeyId: {fromEnv: A, fromFile: B}}\n",
			wantErr:  bootstrap.ErrInvalidSecret,
			wantPath: "connections.a.credentials.accessKeyId",
			wantLine: 6,
		},
		{
			name: "bad environment variable name",
			doc: "version: 2\nconnections:\n  a:\n    type: s3\n    region: r\n" +
				"    credentials: {type: static, accessKeyId: {fromEnv: \"a b\"}, secretAccessKey: {fromEnv: S}}\n",
			wantErr:  bootstrap.ErrInvalidSecret,
			wantPath: "connections.a.credentials.accessKeyId.fromEnv",
			wantLine: 6,
		},
		{
			name: "static credentials need both keys",
			doc: "version: 2\nconnections:\n  a:\n    type: s3\n    region: r\n" +
				"    credentials: {type: static, accessKeyId: {fromEnv: A}}\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "connections.a.credentials.secretAccessKey",
			wantLine: 6,
		},
		{
			name:    "credentials key of another credentials type",
			doc:     "version: 2\nconnections:\n  a:\n    type: s3\n    credentials: {roleArn: arn}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "connections.a.credentials.roleArn", wantLine: 5,
		},
		{
			name:    "unknown credentials type",
			doc:     "version: 2\nconnections:\n  a:\n    type: s3\n    credentials: {type: magic}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.a.credentials.type", wantLine: 5,
		},
	})
}

func TestParseErrorsReferences(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name:    "exporter field of another kind",
			doc:     "version: 2\nexporters:\n  e:\n    kind: log\n    bucket: b\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: pathExporterBucket, wantLine: 5,
		},
		{
			name:    "unknown exporter kind",
			doc:     "version: 2\nexporters:\n  e:\n    kind: carrier-pigeon\n",
			wantErr: bootstrap.ErrUnknownType, wantPath: "exporters.e.kind", wantLine: 4,
		},
		{
			name:    "exporter required field",
			doc:     "version: 2\nexporters:\n  e:\n    kind: file\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "exporters.e.outputDir", wantLine: 3,
		},
		{
			name: "redshift needs cluster or workgroup",
			doc: "version: 2\nconnections:\n  w: {type: redshift}\nexporters:\n" +
				"  e:\n    kind: redshift\n    connection: w\n    database: d\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathExporter,
			wantLine: 5,
		},
		{
			name:    "notifier required field",
			doc:     "version: 2\nnotifiers:\n  n:\n    kind: slack\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "notifiers.n.webhookUrl", wantLine: 3,
		},
		{
			name:    "unknown notifier kind",
			doc:     "version: 2\nnotifiers:\n  n:\n    kind: sms\n",
			wantErr: bootstrap.ErrUnknownType, wantPath: "notifiers.n.kind", wantLine: 4,
		},
		{
			name:    "unknown protocol",
			doc:     "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1\", protocols: [spdy]}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "server.listeners[0].protocols[0]", wantLine: 4,
		},
		{
			name:    "bad listener address",
			doc:     "version: 2\nserver:\n  listeners:\n    - {name: api, address: nope}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: tcServerListeners0Address, wantLine: 4,
		},
		{
			name:    "no api listener",
			doc:     "version: 2\nserver:\n  listeners:\n    - {name: ops, address: \":2\", role: ops}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "server.listeners", wantLine: 3,
		},
		{
			name:    "bad log level",
			doc:     "version: 2\nobservability:\n  logging: {level: loud}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: levelPath, wantLine: 3,
		},
		{
			name: "syntax error", doc: "version: 2\nserver: [\n",
			wantErr: bootstrap.ErrSyntax,
		},
		{
			name: "wrong shape", doc: "version: 2\nconnections: [a]\n",
			wantErr: bootstrap.ErrSyntax, wantPath: tcConnections, wantLine: 2,
		},
		{
			name: "root is a list", doc: "- a\n",
			wantErr: bootstrap.ErrSyntax,
		},
	})
}

func TestVersionGate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
	}{
		{name: "missing version", doc: "connections:\n  a: {type: s3, region: r}\n"},
		{name: "empty file", doc: ""},
		{name: "version 1", doc: v1Doc},
		{name: "version 3", doc: "version: 3\n"},
		{name: "version as string", doc: "version: \"2\"\n"},
		{name: "a v1 file", doc: "retrievers:\n  - kind: file\n    path: ./flags.yaml\nlisten: 1031\n"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(tcase.doc), nil, options(nil, nil, false))
			require.ErrorIs(t, err, bootstrap.ErrVersionRequired)
			assert.Contains(t, err.Error(), "version 2 required")
		})
	}
}

func TestParseValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		wantListener string
		wantCacheDir string
		wantKeys     int
		inline       bool
	}{
		{name: "version only", doc: v2Doc, wantListener: defaultAPI},
		{
			name:         "connections only",
			doc:          "version: 2\nconnections:\n  a: {type: s3, region: r}\n",
			wantListener: defaultAPI,
		},
		{
			name:     "admin keys are plain strings without the development flag",
			doc:      "version: 2\nauth:\n  adminKeys: [key-admin-one, {fromEnv: K}]\n",
			wantKeys: 2, wantListener: defaultAPI,
		},
		{
			name: "inline secret with the development flag",
			doc: "version: 2\nconnections:\n  a:\n    type: s3\n    region: r\n" +
				"    credentials: {type: static, accessKeyId: x, secretAccessKey: y}\n",
			inline:       true,
			wantListener: defaultAPI,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tcase.doc), nil, options(nil, nil, tcase.inline))
			require.NoError(t, err)
			assert.Equal(t, 2, cfg.Version)
			assert.Len(t, cfg.Auth.AdminKeys, tcase.wantKeys)
			assert.Equal(t, tcase.wantCacheDir, cfg.CacheDir)
			assert.Equal(t, tcase.wantListener, cfg.Server.Listeners[0].Address)
		})
	}
}

func TestDefaults(t *testing.T) {
	t.Parallel()

	doc := control + "flagSets:\n  sources: [{connection: control}]\n"
	cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
	require.NoError(t, err)

	s3Conn := cfg.Connections["control"].S3
	require.NotNil(t, s3Conn)

	assert.Equal(t, tc60S, cfg.FlagSets.PollInterval.String())
	assert.InDelta(t, 0.1, *cfg.FlagSets.Jitter, 0)
	assert.Equal(t, bootstrap.CredentialsChain, s3Conn.Credentials.Type)
	assert.Equal(t, "10s", s3Conn.Timeouts.Connect.String())
	assert.Equal(t, "30s", s3Conn.Timeouts.Request.String())
	assert.Equal(t, 3, *s3Conn.Retry.MaxAttempts)
	assert.Equal(t, "20s", s3Conn.Retry.MaxBackoff.String())
	assert.Equal(t, bootstrap.ChecksumWhenSupported, s3Conn.RequestChecksumCalculation)
	assert.Equal(t, bootstrap.ChecksumWhenSupported, s3Conn.ResponseChecksumValidation)

	sets := cfg.FlagSets
	assert.Equal(t, tc60S, sets.PollInterval.String())
	assert.InDelta(t, 0.1, *sets.Jitter, 0)
	assert.Equal(t, 20000, *sets.MaxObjects)

	assert.Equal(t, "info", cfg.Observability.Logging.Level)
	assert.Equal(t, logFormatDefault, cfg.Observability.Logging.Format)
	assert.True(t, *cfg.Observability.Metrics.Enabled)
	assert.Empty(t, cfg.Observability.Tracing.Sampler)
	assert.Equal(t, []string{bootstrap.ProtocolHTTP1}, cfg.Server.Listeners[0].Protocols)
	assert.Equal(t, "api", cfg.Server.Listeners[0].Role)
}

func TestEnvOverrides(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nobservability:\n  logging: {level: warn, format: text}\n" +
		"server:\n  listeners:\n    - {name: web, address: \":9000\"}\n" +
		"connections:\n  control: {type: s3, region: r, bucket: b}\n" +
		"flagSets:\n  sources: [{connection: control}]\n  cacheDir: /file\n"

	tests := []struct {
		env           envMap
		flags         bootstrap.Overrides
		name          string
		wantLevel     string
		wantFormat    string
		wantKey       string
		wantState     string
		wantAddresses []string
	}{}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), &tcase.flags, options(tcase.env, nil, false))
			require.NoError(t, err)

			var addrs []string
			for _, l := range cfg.Server.Listeners {
				addrs = append(addrs, l.Address)
			}

			assert.Equal(t, tcase.wantLevel, cfg.Observability.Logging.Level)
			assert.Equal(t, tcase.wantFormat, cfg.Observability.Logging.Format)
			assert.Equal(t, tcase.wantAddresses, addrs)
			assert.Equal(t, tcase.wantState, cfg.CacheDir)
		})
	}
}

func TestEnvOverridesWithoutCacheDir(t *testing.T) {
	t.Parallel()

	env := envMap{bootstrap.EnvCacheDir: "/s", bootstrap.EnvOpsListen: ":2"}

	cfg, err := bootstrap.Parse([]byte(v2Doc), nil, options(env, nil, false))
	require.NoError(t, err)
	assert.Equal(t, "/s", cfg.CacheDir)
	assert.Len(t, cfg.Server.Listeners, 2)
}

func TestEnvOverrideIsValidated(t *testing.T) {
	t.Parallel()

	env := envMap{bootstrap.EnvLogLevel: levelLoud}

	_, err := bootstrap.Parse([]byte(v2Doc), nil, options(env, nil, false))
	require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
}

func TestLoad(t *testing.T) {
	t.Parallel()

	const withSets = v2Doc + "connections: {a: {type: file, path: /srv}}\nflagSets: {sources: [{connection: a}]}\n"

	files := fileMap{etcA: withSets, etcBad: v1Doc, "/etc/nosets.yaml": v2Doc}

	tests := []struct {
		wantErr error
		opts    func(envMap) bootstrap.LoadOptions
		env     envMap
		name    string
		wantMsg string
		flags   bootstrap.Overrides
	}{
		{name: "flag path", flags: bootstrap.Overrides{Config: etcA}},
		{name: "env path", env: envMap{bootstrap.EnvConfig: etcA}},
		{name: "no path", wantErr: bootstrap.ErrNoConfigPath},
		{
			name:    "a file without flagSets has nothing to serve",
			flags:   bootstrap.Overrides{Config: "/etc/nosets.yaml"},
			wantErr: bootstrap.ErrNoFlagSets,
		},
		{name: "v1 file", flags: bootstrap.Overrides{Config: etcBad}, wantErr: bootstrap.ErrVersionRequired},
		{
			name:    "unreadable",
			flags:   bootstrap.Overrides{Config: "/etc/none.yaml"},
			wantMsg: "read bootstrap file /etc/none.yaml",
		},
		{
			name: noReader, flags: bootstrap.Overrides{Config: etcA}, wantErr: bootstrap.ErrNoReader,
			opts: func(e envMap) bootstrap.LoadOptions {
				return bootstrap.LoadOptions{
					LookupEnv:          e.lookup,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				}
			},
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			opts := options(tcase.env, files, false)
			if tcase.opts != nil {
				opts = tcase.opts(tcase.env)
			}

			cfg, err := bootstrap.Load(&tcase.flags, opts)

			switch {
			case tcase.wantErr != nil:
				require.ErrorIs(t, err, tcase.wantErr)
			case tcase.wantMsg != "":
				require.ErrorContains(t, err, tcase.wantMsg)
			default:
				require.NoError(t, err)
				assert.Equal(t, 2, cfg.Version)
			}
		})
	}
}

func TestLoadWithoutEnvironment(t *testing.T) {
	t.Parallel()

	_, err := bootstrap.Load(nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.ErrorIs(t, err, bootstrap.ErrNoConfigPath)
	assert.NotErrorIs(t, err, bootstrap.ErrNoReader)
}
