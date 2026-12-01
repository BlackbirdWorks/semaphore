package relaycore_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/internal/connection"
)

func TestNewErrors(t *testing.T) {
	t.Parallel()

	const awsDoc = "version: 2\nconnections:\n  s3c:\n    type: s3\n    region: us-east-1\n    bucket: b\n" +
		"    credentials:\n" +
		"      type: static\n      accessKeyId: {fromEnv: AK}\n      secretAccessKey: {fromEnv: SK}\n"

	env := map[string]string{"AK": canaryKey, "SK": canarySecret}
	hook := map[string]string{hookEnv: deadURL}
	dir := t.TempDir()

	tests := []struct {
		build    func(t *testing.T) *bootstrap.Config
		wantErr  error
		env      map[string]string
		name     string
		wantPath string
	}{
		{
			name:    "no configuration",
			build:   func(*testing.T) *bootstrap.Config { return nil },
			wantErr: relaycore.ErrNilConfig,
		},
		{
			name: "no flag sets",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, "version: 2\n", bootstrap.LoadOptions{SkipRelayChecks: true})
			},
			wantErr:  relaycore.ErrNoFlagSets,
			wantPath: "flagSets",
		},
		{
			name: "file connection whose directory is missing",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, fileDoc(filepath.Join(dir, "missing"), ""), secretOptions(nil))
			},
			env:      hook,
			wantErr:  objectstore.ErrInvalidConfig,
			wantPath: "connections." + connName + ".path",
		},
		{
			name: "event accelerator that names a connection that is not there",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				cfg := parse(t, awsDoc+controlDoc("s3c", ""), secretOptions(env))
				cfg.FlagSets.EventAccelerator = &bootstrap.EventAccelerator{Connection: "elsewhere"}

				return cfg
			},
			env:      env,
			wantErr:  relaycore.ErrUnknownConnection,
			wantPath: "flagSets.eventAccelerator.connection",
		},
		{
			name: "event accelerator on sources that are not an s3 bucket",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				cfg := parse(t, awsDoc+"  queue: {type: sqs, region: us-east-1, queueUrl: \"http://q.example/1/q\"}\n"+
					"  files: {type: file, path: "+dir+"}\n"+
					"flagSets:\n  sources: [{connection: files}]\n  jitter: 0\n", secretOptions(env))
				cfg.FlagSets.EventAccelerator = &bootstrap.EventAccelerator{Connection: "queue"}

				return cfg
			},
			env:      env,
			wantErr:  relaycore.ErrAcceleratorNeedsS3,
			wantPath: "flagSets.eventAccelerator",
		},
		{
			name: "connection whose spec is invalid carries no credential",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				cfg := parse(t, awsDoc+controlDoc("s3c", ""), secretOptions(env))
				cfg.Connections["s3c"].S3.Region = ""

				return cfg
			},
			env:      env,
			wantErr:  connection.ErrInvalidSpec,
			wantPath: "connections.s3c",
		},
		{
			name: "secret that does not resolve",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, awsDoc+controlDoc("s3c", ""), secretOptions(env))
			},
			env:      nil,
			wantErr:  bootstrap.ErrSecretUnresolved,
			wantPath: "connections.s3c",
		},
		{
			name: "an admin key reference that does not resolve",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, fileDoc(dir, "")+"auth:\n  adminKeys: ["+canaryKey+", {fromEnv: ADMIN_MISSING}]\n",
					secretOptions(hook))
			},
			env:      hook,
			wantErr:  flagruntime.ErrInvalidBootstrap,
			wantPath: "auth.adminKeys",
		},
		{
			name: "exporters that do not build",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, fileDoc(dir, ""), secretOptions(nil))
			},
			env:      nil,
			wantErr:  bootstrap.ErrSecretUnresolved,
			wantPath: "exporters, notifiers",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			core, err := relaycore.New(t.Context(), tcase.build(t), &relaycore.Deps{Secrets: secretOptions(tcase.env)})
			require.Error(t, err)
			assert.Nil(t, core)

			if tcase.wantErr != nil {
				require.ErrorIs(t, err, tcase.wantErr)
			}

			if tcase.wantPath != "" {
				var built *relaycore.BuildError

				require.ErrorAs(t, err, &built)
				assert.Equal(t, tcase.wantPath, built.Path)
			}

			assert.NotContains(t, err.Error(), canaryKey)
			assert.NotContains(t, err.Error(), canarySecret)
		})
	}
}

// A build that fails after the cache directory was opened releases it: the same directory opens again.
func TestFailedBuildReleasesTheCacheDirectory(t *testing.T) {
	t.Parallel()

	dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")

	// the exporters need a variable that the first build does not have: it fails after the cache directory is open
	_, err := relaycore.New(
		t.Context(),
		parse(t, fileDoc(dir, state), secretOptions(map[string]string{hookEnv: deadURL})),
		&relaycore.Deps{Secrets: secretOptions(nil)},
	)
	require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)

	opts := secretOptions(map[string]string{hookEnv: deadURL})

	core, err := relaycore.New(t.Context(), parse(t, fileDoc(dir, state), opts), &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)

	assert.Empty(t, core.Status().CacheDirDisabled, "the failed build did not keep the lock")
	require.NoError(t, core.Shutdown(t.Context()))
}

// Every setting of the flag sets that the bootstrap file accepts builds a core: the boundaries of the interval and of
// the jitter, and the shapes of the sources.
func TestNewBuildsEveryAcceptedFlagSetsSetting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		settings string
	}{
		{name: "interval of one second", settings: "  pollInterval: 1s\n"},
		{name: "jitter zero", settings: "  jitter: 0\n"},
		{name: "jitter just below one", settings: "  jitter: 0.99\n"},
		{name: "a limit of objects", settings: "  maxObjects: 50\n"},
		{name: "a start timeout", settings: "  startTimeout: 1s\n"},
		{name: "defaults", settings: ""},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
				"flagSets:\n  sources: [{connection: " + connName + ", prefix: sets/prod/}]\n" +
				strings.TrimSuffix(tcase.settings, "")

			core, err := relaycore.New(t.Context(), parse(t, doc, secretOptions(nil)), &relaycore.Deps{})
			require.NoError(t, err)
			require.NoError(t, core.Shutdown(t.Context()))
		})
	}
}
