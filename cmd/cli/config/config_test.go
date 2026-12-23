package config_test

import (
	"bytes"
	"embed"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/config"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	validName    = "valid.yaml"
	v1Name       = "v1.yaml"
	cmdValidate  = "validate"
	cmdPrint     = "print"
	fmtJSON      = "json"
	optEffective = "--effective"

	canaryAdminKey = "canary-admin-key-3b8e"
	canaryEnvValue = "canary-env-secret-91c4"

	validFile = `version: 2
connections:
  control:
    type: s3
    region: us-east-1
    bucket: acme-control
    credentials:
      type: static
      accessKeyId: {fromEnv: CONTROL_KEY_ID}
      secretAccessKey: {fromFile: /run/secrets/control-secret}
auth:
  adminKeys:
    - ` + canaryAdminKey + `
    - {fromEnv: ADMIN_KEY}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
`
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

var errWrite = errors.New("disk full")

type failingWriter struct{}

func pollingFile(setting string) string {
	return "version: 2\nconnections:\n  control: {type: s3, region: us-east-1, bucket: b}\n" +
		"flagSets:\n  sources: [{connection: control}]\n  " + setting + "\n"
}

func testFiles() map[string]string {
	return map[string]string{
		validName:      validFile,
		v1Name:         "port: 1031\nretrievers:\n  - kind: file\n",
		"unknown.yaml": "version: 2\nconnections:\n  control:\n    type: s3\n    region: us-east-1\n    bogus: 1\n",
		"syntax.yaml":  "version: 2\nconnections: [unterminated\n",
		"dangling.yaml": `version: 2
connections:
  control: {type: s3, region: us-east-1, bucket: b}
flagSets:
  sources: [{connection: missing}]
`,
		"statedir.yaml": "version: 2\nconnections:\n  control: {type: s3, region: us-east-1, bucket: b}\n" +
			"flagSets:\n  sources: [{connection: control}]\ncontrolPlane:\n  cacheDir: /var/cache\n",
		"fastpoll.yaml":  pollingFile("pollInterval: 500ms"),
		"jitterone.yaml": pollingFile("jitter: 1"),
	}
}

func testDeps() config.Deps {
	return config.Deps{
		LookupEnv: func(name string) (string, bool) {
			env := map[string]string{
				"CONTROL_KEY_ID": canaryEnvValue, "ADMIN_KEY": canaryEnvValue, "SEMAPHORE_LOG_LEVEL": "debug",
			}
			v, ok := env[name]

			return v, ok
		},
		ReadFile: func(name string) ([]byte, error) {
			if data, ok := testFiles()[name]; ok {
				return []byte(data), nil
			}

			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		},
	}
}

func run(t *testing.T, args ...string) (string, error) {
	t.Helper()

	var out, errOut bytes.Buffer

	streams := &helper.Streams{Stdout: &out, Stderr: &errOut}
	err := config.Run(args, streams, testDeps())

	assert.Empty(t, errOut.String(), "the commands print nothing on stderr themselves")

	return out.String(), err
}

func TestValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantFixture string
		wantErr     string
		args        []string
		wantCode    int
	}{
		{name: "valid, text", args: []string{cmdValidate, validName}, wantFixture: "validate_ok.txt"},
		{name: "valid, json", args: []string{cmdValidate, validName, "-o", fmtJSON}, wantFixture: "validate_ok.json"},
		{
			name: "version 1 file, text", args: []string{cmdValidate, v1Name}, wantCode: helper.ExitInvalid,
			wantErr: "v1.yaml: version (line 1): bootstrap config: version 2 required",
		},
		{
			name:        "version 1 file, json",
			args:        []string{cmdValidate, v1Name, "-o", fmtJSON},
			wantCode:    helper.ExitInvalid,
			wantErr:     "version 2 required",
			wantFixture: "validate_v1.json",
		},
		{
			name:     "unknown key names file, path and line",
			args:     []string{cmdValidate, "unknown.yaml"},
			wantCode: helper.ExitInvalid,
			wantErr:  "unknown.yaml: connections.control.bogus (line 6): unknown key",
		},
		{
			name:     "the old name of the cache directory is an unknown key",
			args:     []string{cmdValidate, "statedir.yaml"},
			wantCode: helper.ExitInvalid,
			wantErr: "statedir.yaml: controlPlane (line 6): unknown key: \"controlPlane\" is gone: " +
				"the cache directory is the top-level key \"cacheDir\"",
		},
		{
			name:     "invalid YAML",
			args:     []string{cmdValidate, "syntax.yaml"},
			wantCode: helper.ExitInvalid,
			wantErr:  "syntax.yaml: ",
		},
		{
			name: "dangling reference", args: []string{cmdValidate, "dangling.yaml"}, wantCode: helper.ExitInvalid,
			wantErr: "dangling.yaml: flagSets.sources[0].connection (line 5): unknown connection",
		},
		{
			name: "poll interval the reader refuses", args: []string{cmdValidate, "fastpoll.yaml"},
			wantCode: helper.ExitInvalid,
			wantErr:  "fastpoll.yaml: flagSets.pollInterval (line 6): invalid value: expected at least 1s",
		},
		{
			name: "jitter the reader refuses", args: []string{cmdValidate, "jitterone.yaml"},
			wantCode: helper.ExitInvalid,
			wantErr:  "jitterone.yaml: flagSets.jitter (line 6): invalid value",
		},
		{
			name:     "missing file",
			args:     []string{cmdValidate, "nope.yaml"},
			wantCode: helper.ExitFailure,
			wantErr:  "nope.yaml",
		},
		{
			name:     "no file",
			args:     []string{cmdValidate},
			wantCode: helper.ExitFailure,
			wantErr:  `expected "<file>"`,
		},
		{
			name:     "bad output",
			args:     []string{cmdValidate, validName, "-o", "yaml"},
			wantCode: helper.ExitFailure,
			wantErr:  "--output must be text or json",
		},
		{
			name:     "unknown flag",
			args:     []string{cmdValidate, "--nope"},
			wantCode: helper.ExitFailure,
			wantErr:  "unknown flag --nope",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := run(t, tt.args...)

			if tt.wantCode == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, helper.ExitCodeOf(err), err.Error())
				assert.Contains(t, err.Error(), tt.wantErr)
			}

			if tt.wantFixture != "" {
				fixture.Assert(t, fixturesFS, tt.wantFixture, out)
			} else {
				assert.Empty(t, out, "text output of a failure is the error alone")
			}

			assert.NotContains(t, out+errString(err), canaryAdminKey)
			assert.NotContains(t, out+errString(err), canaryEnvValue)
		})
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}

	return err.Error()
}

func TestPrintEffective(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantFixture string
		wantErr     string
		args        []string
		wantCode    int
	}{
		{name: "text", args: []string{cmdPrint, optEffective, validName}, wantFixture: "print_effective.yaml"},
		{
			name:        fmtJSON,
			args:        []string{cmdPrint, optEffective, validName, "-o", fmtJSON},
			wantFixture: "print_effective.json",
		},
		{
			name:     "needs --effective",
			args:     []string{cmdPrint, validName},
			wantCode: helper.ExitFailure,
			wantErr:  "--effective is required",
		},
		{
			name:     "invalid file",
			args:     []string{cmdPrint, optEffective, v1Name},
			wantCode: helper.ExitInvalid,
			wantErr:  "version 2 required",
		},
		{
			name:     "bad output",
			args:     []string{cmdPrint, optEffective, validName, "-o", "xml"},
			wantCode: helper.ExitFailure,
			wantErr:  "--output must be text or json",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := run(t, tt.args...)

			if tt.wantCode == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, helper.ExitCodeOf(err))
				assert.Contains(t, err.Error(), tt.wantErr)
			}

			if tt.wantFixture != "" {
				fixture.Assert(t, fixturesFS, tt.wantFixture, out)
			}

			assert.NotContains(t, out, canaryAdminKey, "admin keys are redacted")
			assert.NotContains(t, out, canaryEnvValue, "secret references are printed as written, never resolved")
		})
	}
}

func TestPrintEffectiveJSONIsOneDocument(t *testing.T) {
	t.Parallel()

	out, err := run(t, cmdPrint, optEffective, validName, "-o", fmtJSON)
	require.NoError(t, err)

	var doc map[string]any

	require.NoError(t, json.Unmarshal([]byte(out), &doc, jsonkit.Lenient()))
	assert.InDelta(t, 2, doc["version"], 0)
}

func TestConfigWithoutSubcommandShowsHelp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "no args", args: nil},
		{name: "help flag", args: []string{"--help"}},
		{name: "output flag only", args: []string{"-o", fmtJSON}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := run(t, tt.args...)
			require.NoError(t, err)
			assert.Contains(t, out, cmdValidate)
			assert.Contains(t, out, cmdPrint)
		})
	}
}

func TestParseErrorsInJSONMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantCode string
		args     []string
	}{
		{
			name:     "unknown flag with -o json",
			args:     []string{cmdValidate, "--nope", "-o", fmtJSON},
			wantCode: "usage",
		},
		{
			name:     "missing arg with --output=json",
			args:     []string{cmdValidate, "--output=json"},
			wantCode: "usage",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := run(t, tt.args...)
			require.Error(t, err)
			assert.Equal(t, helper.ExitFailure, helper.ExitCodeOf(err))

			var doc struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal([]byte(out), &doc, jsonkit.Lenient()))
			assert.Equal(t, tt.wantCode, doc.Error.Code)
		})
	}
}

func (failingWriter) Write([]byte) (int, error) { return 0, errWrite }

func TestWriteFailuresAreReported(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "validate, text", args: []string{cmdValidate, validName}},
		{name: "validate, json", args: []string{cmdValidate, validName, "-o", fmtJSON}},
		{name: "validate of an invalid file, json", args: []string{cmdValidate, v1Name, "-o", fmtJSON}},
		{name: "print, text", args: []string{cmdPrint, optEffective, validName}},
		{name: "print, json", args: []string{cmdPrint, optEffective, validName, "-o", fmtJSON}},
		{name: "print of an invalid file, json", args: []string{cmdPrint, optEffective, v1Name, "-o", fmtJSON}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streams := &helper.Streams{Stdout: failingWriter{}, Stderr: failingWriter{}}
			err := config.Run(tt.args, streams, testDeps())

			require.ErrorContains(t, err, errWrite.Error())
		})
	}
}

func TestDefaultDepsIsWired(t *testing.T) {
	t.Parallel()

	deps := config.DefaultDeps()
	assert.NotNil(t, deps.LookupEnv)
	assert.NotNil(t, deps.ReadFile)
}

// The client section of a connection is checked by the same code that the relay starts with: a file that the relay
// refuses is not valid, whatever the kind, and no secret is read for it.
func TestValidate_ClientSections(t *testing.T) {
	t.Parallel()

	const wantPath = "connections.v.client"

	tests := []struct {
		name      string
		line      string
		wantError string
	}{
		{name: "http, a proxy", line: `type: http, url: "https://flags.example.com", client: {proxy: x}`,
			wantError: wantPath},
		{name: "http, a good section", line: `type: http, url: "https://flags.example.com", client: {maxIdleConns: 4}`},
		{name: "github, a refused key", line: `type: github, repositorySlug: a/b, client: {tlsClientConfig: {}}`,
			wantError: wantPath},
		{name: "aws, a key with the endpoint", line: `type: s3, bucket: b, region: us-east-1, ` +
			`endpoint: "https://s3.example.com", client: {useFIPSEndpoint: true}`,
			wantError: "cannot be combined with endpoint"},
		{name: "aws, false with the endpoint", line: `type: s3, bucket: b, region: us-east-1, ` +
			`endpoint: "https://s3.example.com", client: {useFIPSEndpoint: false}`},
		{name: "postgresql, a refused parameter", line: `type: postgresql, uri: {fromEnv: PG_URI}, ` +
			`client: {runtimeParams: {search_path: x}}`, wantError: wantPath},
		{name: "postgresql, a good section", line: `type: postgresql, uri: {fromEnv: PG_URI}, client: {maxConns: 2}`},
		{name: "redis, a refused key", line: `type: redis, addresses: ["h:1"], client: {readOnly: true}`,
			wantError: wantPath},
		{name: "redis, the jitter of a sentinel connection", line: `type: redis, ` +
			`sentinel: {masterName: m, addresses: ["s:1"]}, client: {connMaxLifetimeJitter: 1h}`,
			wantError: "the lifetime plus the jitter"},
		{name: "valkey, a refused key", line: `type: valkey, addresses: ["h:1"], client: {disableCache: false}`,
			wantError: wantPath},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			deps := config.Deps{
				LookupEnv: func(string) (string, bool) { return "", false },
				ReadFile: func(string) ([]byte, error) {
					return []byte("version: 2\nconnections:\n  v: {" + tt.line + "}\n" +
						"  s: {type: s3, bucket: b, region: us-east-1}\nflagSets:\n  sources: [{connection: s}]\n"), nil
				},
			}

			var out, errOut bytes.Buffer

			err := config.Run([]string{cmdValidate, "f.yaml"}, &helper.Streams{Stdout: &out, Stderr: &errOut}, deps)

			if tt.wantError == "" {
				require.NoError(t, err)
				assert.Equal(t, "f.yaml: valid\n", out.String())

				return
			}

			require.Error(t, err)
			assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(err), err.Error())
			assert.Contains(t, err.Error(), tt.wantError)
		})
	}
}

func TestPrint_EffectiveRedactsFlagsAPIKeys(t *testing.T) {
	t.Parallel()

	canaryFlagKey := testsecret.Decode("Y2FuYXJ5LWZsYWctYXBpLWtleS05ZjIx")

	doc := "version: 2\nconnections:\n  cp: {type: file, path: /x}\n" +
		"flags:\n  sources: [{connection: cp, prefix: flags/}]\n  apiKeys: [" + canaryFlagKey + "]\n"

	deps := config.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return []byte(doc), nil },
	}

	tests := []struct {
		name string
		args []string
	}{
		{name: "yaml", args: []string{cmdPrint, optEffective, "flags.yaml"}},
		{name: "json", args: []string{cmdPrint, optEffective, "-o", fmtJSON, "flags.yaml"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out, errOut bytes.Buffer

			err := config.Run(tt.args, &helper.Streams{Stdout: &out, Stderr: &errOut}, deps)
			require.NoError(t, err)
			assert.Empty(t, errOut.String())
			assert.NotContains(t, out.String(), canaryFlagKey)
			assert.Contains(t, out.String(), "[REDACTED]")
		})
	}
}
