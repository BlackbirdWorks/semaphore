package manifest_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
)

const (
	infoManifestHasBeenCreated = "  INFO    🎉 Manifest has been created\n"
	flagConfigValid            = "--config=testdata/input/flag.goff.yaml"
	flagManifestDest           = "--flag_manifest_destination"
)

func TestMain(m *testing.M) {
	err := os.Setenv("NO_COLOR", "1")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)

		os.Exit(1)
	}

	m.Run()
}

func TestManifestCmd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		assertError      assert.ErrorAssertionFunc
		name             string
		expectedManifest string
		wantStdout       string
		wantStderr       string
		expectedError    string
		destination      string
		args             []string
	}{
		{
			name:             "should return success if everything is ok",
			args:             []string{flagConfigValid},
			expectedManifest: "testdata/output/flag.goff.json",
			wantStdout:       infoManifestHasBeenCreated,
			assertError:      assert.NoError,
		},
		{
			name:             "should ignore flag without value",
			args:             []string{"--config=testdata/input/flag-no-default.yaml"},
			expectedManifest: "testdata/output/flag-no-default.json",
			wantStdout:       infoManifestHasBeenCreated,
			wantStderr:       " WARNING  flag ignored: no default value provided flag=test-flag\n",
			assertError:      assert.NoError,
		},
		{
			name:             "should ignore flag without variations",
			args:             []string{"--config=testdata/input/flag-no-variations.yaml"},
			expectedManifest: "testdata/output/flag-no-variations.json",
			wantStdout:       infoManifestHasBeenCreated,
			wantStderr:       "  ERROR   flag ignored: no variations provided flag=empty-flag\n",
			assertError:      assert.NoError,
		},
		{
			name:        "should error if the default value cannot be encoded",
			args:        []string{"--config=testdata/input/flag-nan.yaml"},
			assertError: assert.Error,
			// encoding/json/v2 words the start of such an error with "cannot" or "unable to" at random
			expectedError: "unsupported value: NaN",
		},
		{
			name:          "should error if the manifest cannot be written",
			args:          []string{flagConfigValid},
			destination:   "/does/not/exist/manifest.json",
			assertError:   assert.Error,
			expectedError: "writing the flag manifest: write in place: open /does/not/exist/manifest.json: " +
				"no such file or directory",
		},
		{
			name:        "should error if flag type is invalid",
			args:        []string{"--config=testdata/input/flag-invalid-flag-type.yaml"},
			assertError: assert.Error,
			expectedError: "generating the definitions of the manifest: invalid configuration for flag test-flag: " +
				"impossible to find type",
		},
		{
			name:             "should have int as type if float with .0 and int are mixed",
			args:             []string{"--config=testdata/input/flag-int-as-float.yaml"},
			assertError:      assert.NoError,
			expectedManifest: "testdata/output/flag-int-as-float.json",
			wantStdout:       infoManifestHasBeenCreated,
		},
		{
			name:             "should have float as type if 1 float and int are mixed",
			args:             []string{"--config=testdata/input/flag-float-and-int.yaml"},
			assertError:      assert.NoError,
			expectedManifest: "testdata/output/flag-float-and-int.json",
			wantStdout:       infoManifestHasBeenCreated,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tmpManifest := filepath.Join(t.TempDir(), "manifest.json")
			destination := tmpManifest

			if tt.destination != "" {
				destination = tt.destination
			}

			args := append(append([]string{}, tt.args...), flagManifestDest, destination)

			var stdout, stderr bytes.Buffer

			err := manifest.Run(t.Context(), args, &helper.Streams{Stdout: &stdout, Stderr: &stderr})
			tt.assertError(t, err)

			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
			}

			assert.Equal(t, tt.wantStdout, stdout.String(), "stdout is not expected")
			assert.Equal(t, tt.wantStderr, stderr.String(), "stderr is not expected")

			if tt.expectedManifest != "" {
				wantManifest, readFileErr := os.ReadFile(tt.expectedManifest)
				require.NoError(t, readFileErr)

				gotManifest, readFileErr := os.ReadFile(tmpManifest)
				require.NoError(t, readFileErr)
				assert.Equal(t, string(wantManifest), string(gotManifest), "manifest is not expected")
			}
		})
	}
}

func TestManifestMissingRequiredFlag(t *testing.T) {
	t.Parallel()

	var stdout, stderr bytes.Buffer

	err := manifest.Run(
		t.Context(),
		[]string{flagConfigValid},
		&helper.Streams{Stdout: &stdout, Stderr: &stderr},
	)
	require.ErrorContains(t, err, flagManifestDest)
}

type failingWriter struct{}

var errWrite = errors.New("disk full")

func (failingWriter) Write([]byte) (int, error) { return 0, errWrite }

func TestManifestCmdEdgeCases(t *testing.T) {
	t.Parallel()

	assert.NotEmpty(t, (manifest.Cmd{}).Help())

	dir := t.TempDir()
	outFile := filepath.Join(dir, "manifest.json")

	tests := []struct {
		wantErr assert.ErrorAssertionFunc
		stdout  io.Writer
		name    string
		wantOut string
		wantMsg string
		args    []string
		isDisk  bool
	}{
		{
			name:    "help flag prints usage and exits nil",
			args:    []string{"--help"},
			stdout:  &bytes.Buffer{},
			wantErr: assert.NoError,
			wantOut: flagManifestDest,
		},
		{
			name:    "missing config file returns load error",
			args:    []string{"--config=testdata/input/does-not-exist.yaml", flagManifestDest, outFile},
			stdout:  &bytes.Buffer{},
			wantErr: assert.Error,
			wantMsg: "loading the configuration of the manifest",
		},
		{
			name:    "destination directory returns write error",
			args:    []string{flagConfigValid, flagManifestDest, dir},
			stdout:  &bytes.Buffer{},
			wantErr: assert.Error,
			wantMsg: "writing the flag manifest",
		},
		{
			name:    "stdout write failure returns error",
			args:    []string{flagConfigValid, flagManifestDest, outFile},
			stdout:  failingWriter{},
			wantErr: assert.Error,
			isDisk:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stderr bytes.Buffer

			err := manifest.Run(t.Context(), tt.args, &helper.Streams{Stdout: tt.stdout, Stderr: &stderr})
			tt.wantErr(t, err)

			if tt.wantMsg != "" {
				require.ErrorContains(t, err, tt.wantMsg)
			}

			if tt.isDisk {
				require.ErrorIs(t, err, errWrite)
			}

			if buf, ok := tt.stdout.(*bytes.Buffer); ok && tt.wantOut != "" {
				assert.Contains(t, buf.String(), tt.wantOut)
			}
		})
	}
}
