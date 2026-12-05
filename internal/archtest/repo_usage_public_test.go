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
const publicUsageDir = "../../usage/v1"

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
