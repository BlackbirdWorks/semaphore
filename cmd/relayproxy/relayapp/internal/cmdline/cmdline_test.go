package cmdline_test

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp/internal/cmdline"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/buildinfo"
)

const (
	configXYaml = "--config=/x.yaml"
	configFlag  = "--config"
	unknownFlag = "--nope"
	versionFlag = "--version"
	helpFlag    = "--help"

	testVersion   = "v1.2.3"
	cacheDirValue = "/var/s"
	helpName      = "help"
)

func TestParse_HelpAndVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		args        []string
		wantHelp    bool
		wantVersion bool
		wantErr     bool
	}{
		{name: "no argument"},
		{name: "long version", args: []string{versionFlag}, wantVersion: true},
		{name: "short version", args: []string{"-v"}, wantVersion: true},
		{name: "version after the config flag", args: []string{configXYaml, versionFlag}, wantVersion: true},
		{name: "config only", args: []string{configXYaml}},
		{name: "version=false", args: []string{"--version=false", configXYaml}},
		{name: "help=false and version", args: []string{"--help=false", versionFlag}, wantVersion: true},
		{name: helpName, args: []string{helpFlag}, wantHelp: true},
		{name: "short help", args: []string{"-h"}, wantHelp: true},
		{name: "help and version", args: []string{helpFlag, versionFlag}, wantHelp: true, wantVersion: true},
		{name: "version and help", args: []string{versionFlag, helpFlag}, wantHelp: true, wantVersion: true},
		{name: "unknown flag", args: []string{unknownFlag, "-v"}, wantErr: true},
		{name: "unknown flag after help", args: []string{helpFlag, unknownFlag}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := cmdline.Parse(tt.args)
			if tt.wantErr {
				require.ErrorIs(t, err, cmdline.ErrUsage)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantHelp, got.Help)
			assert.Equal(t, tt.wantVersion, got.Version)
		})
	}
}

func TestVersionText(t *testing.T) {
	t.Parallel()

	got := cmdline.VersionText(buildinfo.Linked{Version: testVersion})
	assert.True(t, strings.HasPrefix(got, "semaphore "), got)
	assert.Contains(t, got, "\nfips140: false\n")
}

func TestParse_ConfigValueStartingWithADash(t *testing.T) {
	t.Parallel()

	got, err := cmdline.Parse([]string{configFlag, "-version.yaml"})
	require.NoError(t, err)
	assert.Equal(t, "-version.yaml", got.Overrides.Config)
	assert.False(t, got.Version)
}

func TestParse_Overrides(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    bootstrap.Overrides
		name    string
		args    []string
		wantErr bool
	}{
		{name: "none", args: nil, want: bootstrap.Overrides{}},
		{name: "config", args: []string{configFlag, "/a.yaml"}, want: bootstrap.Overrides{Config: "/a.yaml"}},
		{name: "log level", args: []string{"--log-level=debug"}, want: bootstrap.Overrides{LogLevel: "debug"}},
		{
			name: "log format",
			args: []string{"--log-format", "text"},
			want: bootstrap.Overrides{LogFormat: "text"},
		},
		{name: "listen", args: []string{"--listen=:8080"}, want: bootstrap.Overrides{Listen: ":8080"}},
		{
			name: "ops listen",
			args: []string{"--ops-listen=127.0.0.1:9"},
			want: bootstrap.Overrides{OpsListen: "127.0.0.1:9"},
		},
		{
			name: "cache dir",
			args: []string{"--cache-dir=/var/s"},
			want: bootstrap.Overrides{CacheDir: cacheDirValue, CacheDirGiven: true},
		},
		{name: "cache dir given empty", args: []string{"--cache-dir="}, want: bootstrap.Overrides{CacheDirGiven: true}},
		{
			name: "cache dir value as the next argument",
			args: []string{"--cache-dir", cacheDirValue},
			want: bootstrap.Overrides{CacheDir: cacheDirValue, CacheDirGiven: true},
		},
		{
			name: "cache dir given as an empty next argument",
			args: []string{"--cache-dir", ""},
			want: bootstrap.Overrides{CacheDirGiven: true},
		},
		{name: "an unknown flag", args: []string{unknownFlag}, wantErr: true},
		{
			name: "version is not an override",
			args: []string{versionFlag, "--listen=:1"},
			want: bootstrap.Overrides{Listen: ":1"},
		},
		{name: "a flag without its value", args: []string{"--listen"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := cmdline.Parse(tt.args)
			if tt.wantErr {
				require.ErrorIs(t, err, cmdline.ErrUsage)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, *got.Overrides)
		})
	}
}

// The usage text lists every flag with the environment variable that sets the same thing, and it does not depend on the
// width of the terminal.
func TestUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
	}{
		{name: "the header", want: "Usage: semaphore [flags]"},
		{
			name: "the cache dir",
			want: "--cache-dir=DIR  cacheDir, empty for no cache directory (or " + bootstrap.EnvCacheDir + ")",
		},
		{
			name: "the config file",
			want: "--config=FILE  Location of the bootstrap file (or " + bootstrap.EnvConfig + ")",
		},
		{
			name: "the log level",
			want: "--log-level=LEVEL  observability.logging.level (or " + bootstrap.EnvLogLevel + ")",
		},
		{
			name: "the log format",
			want: "--log-format=FORMAT  observability.logging.format (or " + bootstrap.EnvLogFormat + ")",
		},
		{
			name: "the listen address",
			want: "--listen=ADDR  Address of the api listener (or " + bootstrap.EnvListen + ")",
		},
		{
			name: "the ops address",
			want: "--ops-listen=ADDR  Address of the ops listener (or " + bootstrap.EnvOpsListen + ")",
		},
		{name: "version", want: "-v, --version  Print the version and exit"},
		{name: helpName, want: "-h, --help  Print this help and exit (wins over --version)"},
	}

	got := cmdline.Usage()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, strings.Join(strings.Fields(got), " "), strings.Join(strings.Fields(tt.want), " "))
		})
	}
}

// brokenWriter fails every write.
type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

// WriteUsage writes the usage text, and returns the error of a writer that fails.
func TestWriteUsage(t *testing.T) {
	t.Parallel()

	var out strings.Builder

	require.NoError(t, cmdline.WriteUsage(&out))
	assert.Equal(t, cmdline.Usage(), out.String())

	err := cmdline.WriteUsage(brokenWriter{})
	require.ErrorIs(t, err, io.ErrClosedPipe)
}
