package relayapp_test

import (
	"bytes"
	"embed"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// TestMain pins the clock once for the whole package.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}

const (
	configXYaml = "--config=/x.yaml"
	configFlag  = "--config"
	unknownFlag = "--nope"
	versionFlag = "--version"
	helpFlag    = "--help"

	testVersion   = "v1.2.3"
	stateDirValue = "/var/s"
	helpName      = "help"

	// unknownFlagText is what the parser says of an unknown flag.
	unknownFlagText = "unknown flag"

	// exitUsage is the exit code of a command line that does not parse.
	exitUsage = 2
)

// The help text and the usage printed with an unknown flag are pinned by a fixture file.
func TestHelp(t *testing.T) {
	t.Parallel()

	help := fixture.ReadString(t, fixturesFS, "help.txt")

	tests := []struct {
		name       string
		wantStdout string
		wantStderr string
		args       []string
		wantCode   int
	}{
		{name: helpName, args: []string{helpFlag}, wantStdout: help},
		{
			name: "unknown flag", args: []string{unknownFlag}, wantCode: exitUsage,
			wantStderr: "semaphore: invalid command line: unknown flag --nope\n\n" + help,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := relayapp.Main(t.Context(), tt.args, &stdout, &stderr, noEnv, relayapp.Build{})

			assert.Equal(t, tt.wantCode, code)
			assert.Equal(t, tt.wantStdout, stdout.String())
			assert.Equal(t, tt.wantStderr, stderr.String())
		})
	}
}

// noEnv is the empty environment of the tests: none of them reads the real one.
func noEnv(string) (string, bool) { return "", false }

// Main wires the real environment: it answers --version with the stamped build and exits 0, and a start without a
// file exits 1.
func TestMain_Process(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantStdout string
		wantStderr string
		args       []string
		wantCode   int
	}{
		{name: "version", args: []string{versionFlag}, wantStdout: "semaphore v1.2.3\n"},
		{name: "no file", args: nil, wantCode: 1, wantStderr: "configuration error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := relayapp.Main(t.Context(), tt.args, &stdout, &stderr, noEnv, relayapp.Build{Version: testVersion})

			assert.Equal(t, tt.wantCode, code)
			assert.Contains(t, stdout.String(), tt.wantStdout)
			assert.Contains(t, stderr.String(), tt.wantStderr)
		})
	}
}

// Main hands its environment lookup to the loader: SEMAPHORE_CONFIG names the file, and an override variable is
// applied to it.
func TestMainForwardsTheEnvironment(t *testing.T) {
	t.Parallel()

	file := filepath.Join(t.TempDir(), "bootstrap.yaml")
	require.NoError(t, os.WriteFile(file, []byte(bootstrapDoc(t.TempDir(), "")), 0o600))

	missing := filepath.Join(t.TempDir(), "missing.yaml")

	tests := []struct {
		env        map[string]string
		name       string
		wantStderr string
	}{
		{
			name:       "the file of SEMAPHORE_CONFIG",
			env:        map[string]string{"SEMAPHORE_CONFIG": missing},
			wantStderr: missing,
		},
		{
			name:       "an override variable reaches the loader",
			env:        map[string]string{"SEMAPHORE_CONFIG": file, "SEMAPHORE_LOG_LEVEL": "loud"},
			wantStderr: "set by environment variable SEMAPHORE_LOG_LEVEL",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stderr bytes.Buffer

			lookup := func(name string) (string, bool) {
				value, ok := tt.env[name]

				return value, ok
			}

			code := relayapp.Main(
				t.Context(),
				nil,
				&bytes.Buffer{},
				&stderr,
				lookup,
				relayapp.Build{Version: testVersion},
			)

			assert.Equal(t, 1, code)
			assert.Contains(t, stderr.String(), tt.wantStderr)
		})
	}
}
