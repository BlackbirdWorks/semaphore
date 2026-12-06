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

// loggerUses counts the ways a file of the request path gets the logger out of a context with pkgs/logctx: a call of
// From or Lookup, the same taken as a value (a variable, an argument, a field: the call is then made elsewhere), and a
// dot import of the package, which hides the package name from every call.
func loggerUses(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	name := importAliases(t, file)[logctxImport]
	if name == "." {
		return 1
	}

	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		// a call is a selector too: every reference is counted once, whether it is called or not
		if expr, ok := node.(*ast.SelectorExpr); ok &&
			(isSelector(expr, name, "From") || isSelector(expr, name, "Lookup")) {
			count++
		}

		return true
	})

	return count
}

// TestLoggerUses is the self-test of the rule: the ways to reach the logger of a context that it must find, and the
// code that it must let through.
func TestLoggerUses(t *testing.T) {
	t.Parallel()

	const head = "package p\nimport \"" + logctxImport + "\"\n"

	tests := []struct {
		name string
		src  string
		want int
	}{
		{name: "a call of From", src: head + "func f(c C) { _ = logctx.From(c) }", want: 1},
		{name: "a call of Lookup", src: head + "func f(c C) { _, _ = logctx.Lookup(c) }", want: 1},
		{name: "From as a value", src: head + "var get = logctx.From", want: 1},
		{name: "From as an argument", src: head + "func f() { use(logctx.From) }", want: 1},
		{name: "Lookup as a value", src: head + "var get = logctx.Lookup", want: 1},
		{
			name: "an aliased import",
			src:  "package p\nimport lc \"" + logctxImport + "\"\nfunc f(c C) { _ = lc.From(c) }", want: 1,
		},
		{
			name: "logctx dot import",
			src:  "package p\nimport . \"" + logctxImport + "\"\nfunc f(c C) { _ = From(c) }", want: 1,
		},
		{name: "two uses", src: head + "func f(c C) { _ = logctx.From(c); _ = logctx.From(c) }", want: 2},
		{name: "With puts a logger in", src: head + "func f(c C, l L) { _ = logctx.With(c, l) }", want: 0},
		{name: "another From", src: "package p\nimport \"x/y\"\nfunc f(c C) { _ = y.From(c) }", want: 0},
		{name: "a method named From", src: head + "func f(v V) { _ = v.From() }", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, loggerUses(t, "p.go", tt.src))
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

			if loggerUses(t, path, nil) > 0 {
				rel, _ := filepath.Rel("../..", path)
				found = append(found, filepath.ToSlash(rel))
			}

			return nil
		})
		require.NoError(t, err)
	}

	slices.Sort(found)

	assert.Empty(t, found, "use %s: the context of a request carries its logger there", requestLogDoc)
}
