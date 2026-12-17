package schemagen_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/jsonschema-generator/schemagen"
)

const (
	repoRoot      = "../../.."
	fileFlag      = "flag.json"
	fileBootstrap = "bootstrap.json"
)

// TestGenerate_MatchesCommittedFiles pins the output of the command: the files it writes are the committed ones.
func TestGenerate_MatchesCommittedFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	var stdout, stderr bytes.Buffer

	err := schemagen.Generate(&schemagen.Config{
		SchemaLocation:          filepath.Join(dir, fileFlag),
		BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
		FlagspecSchemaDir:       dir,
		ReferenceLocation:       filepath.Join(dir, "schema.md"),
		Root:                    repoRoot,
	}, &stdout, &stderr)
	require.NoError(t, err)

	assert.Equal(t, "Writing jsonschema to "+filepath.Join(dir, fileFlag)+"\n", stdout.String())
	assert.Contains(t, stderr.String(), "Writing schema reference")

	for _, pair := range [][2]string{
		{fileFlag, ".schema/flag-schema.json"},
		{fileBootstrap, ".schema/bootstrap-schema.json"},
		{"flagsetfile-schema.json", ".schema/flagsetfile-schema.json"},
		{"segments-schema.json", ".schema/segments-schema.json"},
		{"schema.md", "docs/reference/schema.md"},
		{"schema.md", "docs/userguide/reference/schema.md"},
	} {
		written, committed := pair[0], pair[1]

		got, readErr := os.ReadFile(filepath.Join(dir, written))
		require.NoError(t, readErr)

		want, readErr := os.ReadFile(filepath.Join(repoRoot, committed))
		require.NoError(t, readErr)

		assert.Equal(t, string(want), string(got), "%s is the committed %s: run task docs-schema", written, committed)
	}
}

func TestGenerate_Parts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cfg   func(dir string) schemagen.Config
		name  string
		files []string
	}{
		{
			name:  "flag schema only",
			files: []string{fileFlag},
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{SchemaLocation: filepath.Join(dir, fileFlag)}
			},
		},
		{
			name:  "with the bootstrap schema",
			files: []string{fileFlag, fileBootstrap},
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, fileFlag),
					BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
				}
			},
		},
		{
			name:  "with the flagspec schemas, no reference",
			files: []string{fileFlag, fileBootstrap, "flagsetfile-schema.json", "segments-schema.json"},
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, fileFlag),
					BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
					FlagspecSchemaDir:       dir,
					Root:                    repoRoot,
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			cfg := tt.cfg(dir)

			require.NoError(t, schemagen.Generate(&cfg, &bytes.Buffer{}, &bytes.Buffer{}))

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)

			names := make([]string, 0, len(entries))

			for _, entry := range entries {
				names = append(names, entry.Name())
			}

			assert.ElementsMatch(t, tt.files, names)
		})
	}
}

func TestGenerate_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cfg     func(dir string) schemagen.Config
		wantErr string
	}{
		{
			name:    "no schema location",
			cfg:     func(string) schemagen.Config { return schemagen.Config{} },
			wantErr: "schema-location is required",
		},
		{
			name: "flag schema not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{SchemaLocation: filepath.Join(dir, "missing", fileFlag)}
			},
			wantErr: "impossible to write jsonschema file to",
		},
		{
			name: "bootstrap schema not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, fileFlag),
					BootstrapSchemaLocation: filepath.Join(dir, "missing", fileBootstrap),
				}
			},
			wantErr: "impossible to write jsonschema file to",
		},
		{
			name: "sources not found from the root",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, fileFlag),
					BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
					FlagspecSchemaDir:       dir,
					Root:                    filepath.Join(dir, "nowhere"),
				}
			},
			wantErr: "generate the jsonschema of a file of the users",
		},
		{
			name: "flagspec directory not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, fileFlag),
					BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
					FlagspecSchemaDir:       filepath.Join(dir, "missing"),
					Root:                    repoRoot,
				}
			},
			wantErr: "write jsonschema file to",
		},
		{
			name: "reference not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, fileFlag),
					BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
					FlagspecSchemaDir:       dir,
					ReferenceLocation:       filepath.Join(dir, "missing", "schema.md"),
					Root:                    repoRoot,
				}
			},
			wantErr: "write the schema reference to",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := tt.cfg(t.TempDir())

			err := schemagen.Generate(&cfg, &bytes.Buffer{}, &bytes.Buffer{})
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		args       func(dir string) []string
		name       string
		wantErr    string
		wantStdout string
		wantFiles  []string
		wantCode   int
	}{
		{
			name:       "help is not an error",
			args:       func(string) []string { return []string{"--help"} },
			wantStdout: "--flagspec-schema-dir=STRING",
		},
		{
			name:       "short help",
			args:       func(string) []string { return []string{"-h"} },
			wantStdout: "--schema-location=STRING",
		},
		{
			name:     "schema location is required",
			args:     func(string) []string { return nil },
			wantErr:  "missing flags: --schema-location=STRING",
			wantCode: 1,
		},
		{
			name:     "unknown flag",
			args:     func(string) []string { return []string{"--schema-location=x", "--nope"} },
			wantErr:  "unknown flag --nope",
			wantCode: 1,
		},
		{
			name:     "empty schema location",
			args:     func(string) []string { return []string{"--schema-location="} },
			wantErr:  "schema-location is required",
			wantCode: 1,
		},
		{
			name:       "writes the flag schema",
			args:       func(dir string) []string { return []string{"--schema-location", filepath.Join(dir, fileFlag)} },
			wantStdout: "Writing jsonschema to ",
			wantFiles:  []string{fileFlag},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()

			var stdout, stderr bytes.Buffer

			err := schemagen.Run(tt.args(dir), &stdout, &stderr)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Contains(t, stdout.String(), tt.wantStdout)

			entries, readErr := os.ReadDir(dir)
			require.NoError(t, readErr)
			assert.Len(t, entries, len(tt.wantFiles))

			code := schemagen.Main(tt.args(t.TempDir()), &bytes.Buffer{}, &bytes.Buffer{})
			assert.Equal(t, tt.wantCode, code)
		})
	}
}

func TestMainExitCode(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer

	assert.Equal(t, 1, schemagen.Main([]string{"--nope"}, &bytes.Buffer{}, &stderr))
	assert.Contains(t, stderr.String(), "unknown flag --nope")
}

// The files are written through the WriteFile seam, in the order of their names, with the mode 0600.
func TestGenerate_WritesThroughTheSeamInOrder(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	var (
		paths []string
		perms []os.FileMode
	)

	err := schemagen.Generate(&schemagen.Config{
		SchemaLocation:          filepath.Join(dir, fileFlag),
		BootstrapSchemaLocation: filepath.Join(dir, fileBootstrap),
		FlagspecSchemaDir:       dir,
		ReferenceLocation:       filepath.Join(dir, "schema.md"),
		Root:                    repoRoot,
		WriteFile: func(path string, _ []byte, perm os.FileMode) error {
			paths = append(paths, path)
			perms = append(perms, perm)

			return nil
		},
	}, &bytes.Buffer{}, &bytes.Buffer{})
	require.NoError(t, err)

	want := []string{
		filepath.Join(dir, fileFlag), filepath.Join(dir, fileBootstrap),
		filepath.Join(dir, "flagsetfile-schema.json"), filepath.Join(dir, "segments-schema.json"),
		filepath.Join(dir, "schema.md"),
	}
	assert.Equal(t, want, paths)

	for _, perm := range perms {
		assert.Equal(t, os.FileMode(0o600), perm)
	}

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries, "nothing reached the disk through the seam")
}
