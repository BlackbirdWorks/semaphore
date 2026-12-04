package archtest_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestClientGo_OnlyTheConfigMapStore: client-go is imported by the ConfigMap flag store, by the Go module retriever of
// the same API and by the CLI that builds that retriever, and by no other package (the relay must not link it for
// anything else).
func TestClientGo_OnlyTheConfigMapStore(t *testing.T) {
	t.Parallel()

	allowed := []string{
		"internal/relay/flagsource/objectstore/configmapstore", "retriever/k8sretriever",
		"cmd/cli/evaluate/retrieverconf/init",
	}

	err := filepath.WalkDir("../..", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return walkErr
		}

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		require.NoError(t, parseErr)

		dir, relErr := filepath.Rel("../..", filepath.Dir(path))
		require.NoError(t, relErr)

		for _, spec := range file.Imports {
			imported, _ := strconv.Unquote(spec.Path.Value)
			if strings.HasPrefix(imported, "k8s.io/client-go") && !slices.Contains(allowed, filepath.ToSlash(dir)) {
				assert.Fail(t, "client-go imported outside its adapters", "%s imports %s", path, imported)
			}
		}

		return nil
	})
	require.NoError(t, err)
}
