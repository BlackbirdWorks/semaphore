package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	logctxImport  = "github.com/blackbirdworks/semaphore/pkgs/logctx"
	humaPrefix    = "github.com/danielgtaylor/huma"
	humaMWPrefix  = "github.com/blackbirdworks/huma-middleware"
	requestLogDoc = "internal/relay/requestlog.From"
)

// TestLibraryHasNoHTTPFramework fails when the packages that the library, the command line and the carrier of the
// logger in a context are made of depend on the HTTP framework of the relay (huma and its middleware): whoever embeds
// the library or runs the command line would compile and link a router and its validation stack. The request logger
// of the relay is reached through internal/relay/requestlog, not through pkgs/logctx.
func TestLibraryHasNoHTTPFramework(t *testing.T) {
	t.Parallel()

	patterns := []string{"./pkgs/logctx", ".", "./cmd/cli", "./exporter/...", "./retriever/..."}

	for _, pattern := range patterns {
		t.Run(pattern, func(t *testing.T) {
			t.Parallel()

			cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "-f", "{{.ImportPath}}", pattern)
			cmd.Dir = repoRoot
			cmd.Env = append(cmd.Environ(), "GOWORK=off", "CGO_ENABLED=0", "GOFLAGS=")

			out, err := cmd.Output()
			require.NoError(t, err)

			var found []string

			for dep := range strings.FieldsSeq(string(out)) {
				if strings.HasPrefix(dep, humaPrefix) || strings.HasPrefix(dep, humaMWPrefix) {
					found = append(found, dep)
				}
			}

			assert.Empty(t, found, "%s depends on the HTTP framework: keep it in internal/relay", pattern)
		})
	}
}

// TestRequestPathLoggerFromRequestlog fails when the handlers, helpers, services and HTTP layer of the relay pull
// the logger of a request with logctx.From: a request context carries the request logger of the logging middleware,
// which only requestlog.From knows, so logctx.From would hand them the default logger and their lines would lose the
// attributes of the request. The background code of the relay and the library keep logctx.From.
func TestRequestPathLoggerFromRequestlog(t *testing.T) {
	t.Parallel()

	var found []string

	for _, dir := range []string{
		"../../internal/relay/handler", "../../internal/relay/api", "../../internal/relay/helper",
		"../../internal/relay/service", "../../internal/relay/corehttp",
	} {
		err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}

			if entry.IsDir() && entry.Name() == "opentelemetry" {
				return filepath.SkipDir // the start-up wiring: the context of the process, never of a request
			}

			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}

			file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			require.NoError(t, parseErr)

			names := importAliases(t, file)

			ast.Inspect(file, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if ok && isSelector(call.Fun, names[logctxImport], "From") {
					rel, _ := filepath.Rel("../..", path)
					found = append(found, filepath.ToSlash(rel))
				}

				return true
			})

			return nil
		})
		require.NoError(t, err)
	}

	slices.Sort(found)

	assert.Empty(t, found, "use %s: the context of a request carries its logger there", requestLogDoc)
}
