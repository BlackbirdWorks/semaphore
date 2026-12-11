package apisurface_test

import (
	"embed"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/apisurface"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// TestDeclarations: exported declarations only, no bodies, methods of unexported types and test files left out, a type
// of another package named by its import path (not the alias of the file), in sorted order.
func TestDeclarations(t *testing.T) {
	t.Parallel()

	got := strings.Join(apisurface.Declarations(t, "testdata/sample"), "\n") + "\n"

	fixture.Assert(t, fixturesFS, "sample.txt", got)
	assert.NotContains(t, got, "hidden")
	assert.NotContains(t, got, "Skipped")
	assert.NotContains(t, got, "WindowsOnly")
	assert.NotContains(t, got, "Ignored")
}

// TestPackages: a directory is a package when it holds a production file of the build; internal and testdata
// directories, test-only directories and directories of files that the build leaves out are not, and a package added to
// the tree is found without being named anywhere.
const deepDir = "a/deep"

func TestPackages(t *testing.T) {
	t.Parallel()

	base := map[string]string{
		"root.go":                 "package root",
		"root_test.go":            "package root_test",
		"a/a.go":                  "package a",
		"a/deep/deep.go":          "package deep",
		"internal/hidden.go":      "package hidden",
		"a/internal/hidden.go":    "package hidden",
		"testdata/data.go":        "package data",
		"onlytests/x_test.go":     "package onlytests_test",
		"windows/w_windows.go":    "package windows",
		"ignored/ignored.go":      "//go:build ignore\n\npackage ignored",
		"docs/readme.txt":         "no go file",
		"a/deep/testdata/skip.go": "package skip",
	}

	tests := []struct {
		name  string
		extra map[string]string
		want  []string
	}{
		{name: "the tree as it is", want: []string{".", "a", deepDir}},
		{
			name:  "a new package is found",
			extra: map[string]string{"b/new/new.go": "package new"},
			want:  []string{".", "a", deepDir, "b/new"},
		},
		{
			name:  "a new package with a file of the build only",
			extra: map[string]string{"c/c_linux.go": "package c", "d/d_darwin.go": "package d"},
			want:  []string{".", "a", deepDir, "c"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()

			for _, files := range []map[string]string{base, tt.extra} {
				for name, content := range files {
					file := filepath.Join(root, filepath.FromSlash(name))

					require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
					require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
				}
			}

			assert.Equal(t, tt.want, apisurface.Packages(t, root))
		})
	}
}
