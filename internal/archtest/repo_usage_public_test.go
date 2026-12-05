package archtest_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// publicUsageDir is the public, versioned reader of the usage counts. A control plane imports it without the relay.
const publicUsageDir = "../../sdk/v1/usage"

// TestUsagePublic_PathAndName fails when the public package is not at sdk/v1/usage with the package name usage (so a
// v2 changes the import line and nothing else), or when anything exists under the old usage/ directory.
func TestUsagePublic_PathAndName(t *testing.T) {
	t.Parallel()

	files, err := filepath.Glob(filepath.Join(publicUsageDir, "*.go"))
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, path := range files {
		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.PackageClauseOnly)
		require.NoError(t, parseErr)

		assert.Contains(t, []string{"usage", "usage_test"}, file.Name.Name, "package clause of %s", filepath.Base(path))
	}

	_, statErr := os.Stat("../../usage")
	assert.True(t, os.IsNotExist(statErr), "the old usage/ directory must not exist")
}

// TestUsagePublic_ImportBoundary fails when the public usage package imports anything but the standard library and
// valkey-go: no internal package, no relay, no exporter framework, no huma, no tracing library.
func TestUsagePublic_ImportBoundary(t *testing.T) {
	t.Parallel()

	files, err := filepath.Glob(filepath.Join(publicUsageDir, "*.go"))
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}

		src, readErr := os.ReadFile(path)
		require.NoError(t, readErr)

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
		require.NoError(t, parseErr)

		for _, spec := range file.Imports {
			importPath, _ := strconv.Unquote(spec.Path.Value)
			first, _, _ := strings.Cut(importPath, "/")
			standard := !strings.Contains(first, ".")

			assert.True(t, standard || importPath == pkgValkeyGo, "%s imports %s", filepath.Base(path), importPath)
		}
	}
}
