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

const repoRoot = "../../.."

// TestGenerate_MatchesCommittedFiles pins the output of the command: the files it writes are the committed ones.
func TestGenerate_MatchesCommittedFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	var stdout, stderr bytes.Buffer

	err := schemagen.Generate(&schemagen.Config{
		SchemaLocation:          filepath.Join(dir, "flag.json"),
		BootstrapSchemaLocation: filepath.Join(dir, "bootstrap.json"),
		ControlPlaneSchemaDir:   dir,
		ReferenceLocation:       filepath.Join(dir, "schema.md"),
		Root:                    repoRoot,
	}, &stdout, &stderr)
	require.NoError(t, err)

	assert.Equal(t, "Writing jsonschema to "+filepath.Join(dir, "flag.json")+"\n", stdout.String())
	assert.Contains(t, stderr.String(), "Writing schema reference")

	for written, committed := range map[string]string{
		"flag.json":               ".schema/flag-schema.json",
		"bootstrap.json":          ".schema/bootstrap-schema.json",
		"flagsetfile-schema.json": ".schema/flagsetfile-schema.json",
		"segments-schema.json":    ".schema/segments-schema.json",
		"schema.md":               "docs/reference/schema.md",
	} {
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
		name  string
		files []string
		cfg   func(dir string) schemagen.Config
	}{
		{
			name:  "flag schema only",
			files: []string{"flag.json"},
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{SchemaLocation: filepath.Join(dir, "flag.json")}
			},
		},
		{
			name:  "with the bootstrap schema",
			files: []string{"flag.json", "bootstrap.json"},
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, "flag.json"),
					BootstrapSchemaLocation: filepath.Join(dir, "bootstrap.json"),
				}
			},
		},
		{
			name:  "with the control plane schemas, no reference",
			files: []string{"flag.json", "bootstrap.json", "flagsetfile-schema.json", "segments-schema.json"},
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, "flag.json"),
					BootstrapSchemaLocation: filepath.Join(dir, "bootstrap.json"),
					ControlPlaneSchemaDir:   dir,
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

			var names []string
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
				return schemagen.Config{SchemaLocation: filepath.Join(dir, "missing", "flag.json")}
			},
			wantErr: "impossible to write jsonschema file to",
		},
		{
			name: "bootstrap schema not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, "flag.json"),
					BootstrapSchemaLocation: filepath.Join(dir, "missing", "bootstrap.json"),
				}
			},
			wantErr: "impossible to write jsonschema file to",
		},
		{
			name: "sources not found from the root",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, "flag.json"),
					BootstrapSchemaLocation: filepath.Join(dir, "bootstrap.json"),
					ControlPlaneSchemaDir:   dir,
					Root:                    filepath.Join(dir, "nowhere"),
				}
			},
			wantErr: "generate the jsonschema of a file of the users",
		},
		{
			name: "control plane directory not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, "flag.json"),
					BootstrapSchemaLocation: filepath.Join(dir, "bootstrap.json"),
					ControlPlaneSchemaDir:   filepath.Join(dir, "missing"),
					Root:                    repoRoot,
				}
			},
			wantErr: "write jsonschema file to",
		},
		{
			name: "reference not writable",
			cfg: func(dir string) schemagen.Config {
				return schemagen.Config{
					SchemaLocation:          filepath.Join(dir, "flag.json"),
					BootstrapSchemaLocation: filepath.Join(dir, "bootstrap.json"),
					ControlPlaneSchemaDir:   dir,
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
		name       string
		args       func(dir string) []string
		wantErr    string
		wantStdout string
		wantCode   int
		wantFiles  []string
	}{
		{
			name:       "help is not an error",
			args:       func(string) []string { return []string{"--help"} },
			wantStdout: "--control-plane-schema-dir=STRING",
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
			args:       func(dir string) []string { return []string{"--schema-location", filepath.Join(dir, "flag.json")} },
			wantStdout: "Writing jsonschema to ",
			wantFiles:  []string{"flag.json"},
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
