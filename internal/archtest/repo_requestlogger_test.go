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

// loggerWrappers names the functions and methods of one source that take a context, return a [*slog.Logger] and read
// the logger out of the context with pkgs/logctx in their body: a helper that a request handler could call to get the
// logger without going through requestlog.From. A dot import of pkgs/logctx makes every function with a context
// and a logger result count.
func loggerWrappers(t *testing.T, path string, src any) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	aliases := importAliases(t, file)
	name := aliases[logctxImport]

	var names []string

	for _, decl := range file.Decls {
		funcDecl, ok := decl.(*ast.FuncDecl)
		if !ok || funcDecl.Body == nil || !takesContext(funcDecl.Type.Params, aliases) ||
			!returnsLogger(funcDecl.Type.Results, aliases) {
			continue
		}

		if name == "." || containsLogctxUse(funcDecl.Body, name) {
			names = append(names, funcDecl.Name.Name)
		}
	}

	return names
}

// containsLogctxUse tells whether node reads the logger out of a context with the package that the file calls name.
func containsLogctxUse(node ast.Node, name string) bool {
	found := false

	ast.Inspect(node, func(n ast.Node) bool {
		expr, ok := n.(*ast.SelectorExpr)
		if ok && (isSelector(expr, name, "From") || isSelector(expr, name, "Lookup")) {
			found = true
		}

		return !found
	})

	return found
}

func takesContext(params *ast.FieldList, aliases map[string]string) bool {
	if params == nil {
		return false
	}

	for _, field := range params.List {
		if isSelector(field.Type, aliases["context"], "Context") {
			return true
		}
	}

	return false
}

func returnsLogger(results *ast.FieldList, aliases map[string]string) bool {
	if results == nil {
		return false
	}

	for _, field := range results.List {
		if star, ok := field.Type.(*ast.StarExpr); ok && isSelector(star.X, aliases["log/slog"], "Logger") {
			return true
		}
	}

	return false
}

// callsOf returns the names, of those given, that one source mentions as a function or as a selector (pkg.Name or
// value.Name).
func callsOf(t *testing.T, path string, src any, names []string) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	var found []string

	ast.Inspect(file, func(node ast.Node) bool {
		switch expr := node.(type) {
		case *ast.SelectorExpr:
			if slices.Contains(names, expr.Sel.Name) {
				found = append(found, expr.Sel.Name)
			}
		case *ast.CallExpr:
			if ident, ok := expr.Fun.(*ast.Ident); ok && slices.Contains(names, ident.Name) {
				found = append(found, ident.Name)
			}
		}

		return true
	})

	return found
}

// TestLoggerWrapperCalls is the self-test of the wrapper rule: a helper that takes a context and returns the logger
// of logctx is found, and a call of it from a source is reported, wherever the helper lives.
func TestLoggerWrapperCalls(t *testing.T) {
	t.Parallel()

	const (
		helperHead = "package helper\nimport (\"context\"\n\"log/slog\"\n\"" + logctxImport + "\")\n"
		wrapper    = helperHead + "func Log(ctx context.Context) *slog.Logger { return logctx.From(ctx) }\n"
		callsLog   = "package h\nfunc f(c C) { _ = helper.Log(c) }"
		logName    = "Log"
	)

	tests := []struct {
		name        string
		helper      string
		handler     string
		wantWrapper []string
		wantCalls   []string
	}{
		{
			name: "a wrapper called through its package", helper: wrapper,
			handler:     callsLog,
			wantWrapper: []string{logName}, wantCalls: []string{logName},
		},
		{
			name: "a method wrapper", helper: helperHead +
				"func (s S) Log(ctx context.Context) *slog.Logger { l, _ := logctx.Lookup(ctx); return l }\n",
			handler:     "package h\nfunc f(c C, s S) { _ = s.Log(c) }",
			wantWrapper: []string{logName}, wantCalls: []string{logName},
		},
		{
			name: "a wrapper nobody calls", helper: wrapper,
			handler: "package h\nfunc f(c C) { _ = other.Name(c) }", wantWrapper: []string{logName},
		},
		{
			name: "a function without a context is no wrapper", helper: helperHead +
				"func Log() *slog.Logger { return logctx.From(nil) }\n",
			handler: "package h\nfunc f() { _ = helper.Log() }",
		},
		{
			name: "a function that returns no logger is no wrapper", helper: helperHead +
				"func Log(ctx context.Context) int { _ = logctx.From(ctx); return 1 }\n",
			handler: callsLog,
		},
		{
			name: "logctx.With is no read", helper: helperHead +
				"func Log(ctx context.Context) *slog.Logger { _ = logctx.With(ctx, nil); return nil }\n",
			handler: callsLog,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wrappers := loggerWrappers(t, "helper.go", tt.helper)
			assert.Equal(t, tt.wantWrapper, wrappers)
			assert.Equal(t, tt.wantCalls, callsOf(t, "h.go", tt.handler, wrappers))
		})
	}
}

// requestPathDirs are the directories of the code that serves a request.
func requestPathDirs() []string {
	return []string{
		"../../internal/relay/handler", "../../internal/relay/api", "../../internal/relay/helper",
		"../../internal/relay/service", "../../internal/relay/corehttp",
	}
}

// requestlogDir holds requestlog.From, the one function that reads the logger of a request.
const requestlogDir = "internal/relay/requestlog"

// walkProductionFiles calls visit with the path of every non-test Go file under root, leaving out the hidden
// directories, node_modules and testdata.
func walkProductionFiles(t *testing.T, root string, visit func(path string)) {
	t.Helper()

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		name := entry.Name()
		if entry.IsDir() {
			if (strings.HasPrefix(name, ".") && path != root) || name == dirNodeModules || name == "testdata" {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go") {
			visit(path)
		}

		return nil
	})
	require.NoError(t, err)
}

// TestRequestPathCallsNoLoggerWrapper fails when a file of the request path calls a function, of any package of the
// repository, that wraps logctx.From or logctx.Lookup (takes a context, returns the logger): the wrapper hands the
// request code the default logger, as logctx.From does. Only requestlog.From may do it.
func TestRequestPathCallsNoLoggerWrapper(t *testing.T) {
	t.Parallel()

	var wrappers []string

	walkProductionFiles(t, repoRoot, func(path string) {
		if filepath.ToSlash(filepath.Dir(path)) != filepath.ToSlash(filepath.Join(repoRoot, requestlogDir)) {
			wrappers = append(wrappers, loggerWrappers(t, path, nil)...)
		}
	})

	var found []string

	for _, dir := range requestPathDirs() {
		walkProductionFiles(t, dir, func(path string) {
			for _, call := range callsOf(t, path, nil, wrappers) {
				rel, _ := filepath.Rel("../..", path)
				found = append(found, filepath.ToSlash(rel)+": "+call)
			}
		})
	}

	slices.Sort(found)

	assert.Empty(
		t,
		found,
		"use %s: a function that wraps logctx.From does not know the logger of the request",
		requestLogDoc,
	)
}

// TestRequestPathLoggerFromRequestlog fails when the handlers, helpers, services and HTTP layer of the relay pull
// the logger of a request with logctx.From: a request context carries the request logger of the logging middleware,
// which only requestlog.From knows, so logctx.From would hand them the default logger and their lines would lose the
// attributes of the request. The background code of the relay and the library keep logctx.From.
func TestRequestPathLoggerFromRequestlog(t *testing.T) {
	t.Parallel()

	var found []string

	for _, dir := range requestPathDirs() {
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
