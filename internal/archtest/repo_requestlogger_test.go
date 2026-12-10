package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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

// loggerFunc is a function, method or function variable of one source that could hand out a logger: it returns a
// [*slog.Logger], or a value built with a composite literal (a struct that carries the logger).
type loggerFunc struct {
	name   string
	calls  []string // the names that its body (for a struct: the elements of its literals) calls or selects
	direct bool     // it reads the logger out of a context with pkgs/logctx itself
}

// loggerFuncs lists the loggerFunc of one source:
//   - a function or method that returns a [*slog.Logger], whatever its parameters (a context, a request);
//   - a function or method that returns anything else and builds a composite literal: only the elements of the
//     literals count, so a struct that carries a logger is found when a literal sets the field in the return
//     statement or next to it;
//   - a package-level variable bound to logctx.From or logctx.Lookup, to another name, or to a function literal.
//
// A dot import of pkgs/logctx makes every function that returns a logger count as a reader.
func loggerFuncs(t *testing.T, path string, src any) []loggerFunc {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	aliases := importAliases(t, file)
	scan := loggerScan{aliases: aliases, logctx: aliases[logctxImport]}

	var funcs []loggerFunc

	for _, decl := range file.Decls {
		switch decl := decl.(type) {
		case *ast.FuncDecl:
			funcs = append(funcs, scan.function(decl.Name.Name, decl.Type, decl.Body)...)
		case *ast.GenDecl:
			for _, spec := range decl.Specs {
				if value, ok := spec.(*ast.ValueSpec); ok && len(value.Names) == len(value.Values) {
					for i, ident := range value.Names {
						funcs = append(funcs, scan.variable(ident.Name, value.Values[i])...)
					}
				}
			}
		}
	}

	return funcs
}

// loggerScan reads the functions of one file: aliases are its imports, logctx the name it gives to pkgs/logctx.
type loggerScan struct {
	aliases map[string]string
	logctx  string
}

// function describes one function body, or nothing when it cannot hand out a logger.
func (s loggerScan) function(fname string, typ *ast.FuncType, body *ast.BlockStmt) []loggerFunc {
	if body == nil {
		return nil
	}

	if returnsLogger(typ.Results, s.aliases) {
		return []loggerFunc{{
			name: fname, direct: s.logctx == "." || containsLogctxUse(body, s.logctx), calls: namesIn(body),
		}}
	}

	elements := literalElements(body)
	if typ.Results == nil || len(elements) == 0 {
		return nil
	}

	boxed := loggerFunc{name: fname}

	for _, elt := range elements {
		boxed.direct = boxed.direct || (s.logctx != "." && containsLogctxUse(elt, s.logctx))
		boxed.calls = append(boxed.calls, namesIn(elt)...)
	}

	return []loggerFunc{boxed}
}

// literalElements returns the elements of every composite literal of body.
func literalElements(body *ast.BlockStmt) []ast.Node {
	var elements []ast.Node

	ast.Inspect(body, func(n ast.Node) bool {
		if lit, ok := n.(*ast.CompositeLit); ok {
			for _, elt := range lit.Elts {
				elements = append(elements, elt)
			}
		}

		return true
	})

	return elements
}

// variable reads the value of a package-level variable: a function literal is a function, logctx.From and
// logctx.Lookup are readers, and any other name is a call of that name.
func (s loggerScan) variable(varName string, value ast.Expr) []loggerFunc {
	switch expr := value.(type) {
	case *ast.FuncLit:
		return s.function(varName, expr.Type, expr.Body)
	case *ast.SelectorExpr:
		return []loggerFunc{{
			name: varName, calls: []string{expr.Sel.Name},
			direct: isSelector(expr, s.logctx, "From") || isSelector(expr, s.logctx, "Lookup"),
		}}
	case *ast.Ident:
		return []loggerFunc{{name: varName, calls: []string{expr.Name}}}
	default:
		return nil
	}
}

// namesIn lists the names of the functions that node calls (a bare name) and of everything that it selects.
func namesIn(node ast.Node) []string {
	var names []string

	ast.Inspect(node, func(n ast.Node) bool {
		switch expr := n.(type) {
		case *ast.SelectorExpr:
			names = append(names, expr.Sel.Name)
		case *ast.CallExpr:
			if ident, ok := expr.Fun.(*ast.Ident); ok {
				names = append(names, ident.Name)
			}
		}

		return true
	})

	return names
}

// loggerWrappers names the wrappers among funcs: the functions that read the logger out of a context with
// pkgs/logctx, and, until nothing is added, those that call or take one of the wrappers already found. A helper
// that a request handler could call to get the logger without going through requestlog.From is one of them.
func loggerWrappers(funcs []loggerFunc) []string {
	wrappers := map[string]bool{}

	for _, fn := range funcs {
		if fn.direct {
			wrappers[fn.name] = true
		}
	}

	for changed := true; changed; {
		changed = false

		for _, fn := range funcs {
			if !wrappers[fn.name] && slices.ContainsFunc(fn.calls, func(call string) bool { return wrappers[call] }) {
				wrappers[fn.name] = true
				changed = true
			}
		}
	}

	return slices.Sorted(maps.Keys(wrappers))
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

// TestLoggerWrapperCalls is the self-test of the wrapper rule: every form of helper that hands out the logger of
// logctx is found, and a call of it from a source is reported, wherever the helper lives.
func TestLoggerWrapperCalls(t *testing.T) {
	t.Parallel()

	const (
		helperHead = "package helper\nimport (\"context\"\n\"log/slog\"\n\"" + logctxImport + "\")\n"
		wrapper    = helperHead + "func Log(ctx context.Context) *slog.Logger { return logctx.From(ctx) }\n"
		callsLog   = "package h\nfunc f(c C) { _ = helper.Log(c) }"
		logName    = "Log"
		twice      = "Twice"
		boxed      = "Boxed"
	)

	// calls is the handler of a row: it calls the given function of helper
	calls := func(name string) string { return "package h\nfunc f(c C) { _ = helper." + name + "(c) }" }

	tests := []struct {
		name        string
		handler     string
		helpers     []string
		wantWrapper []string
		wantCalls   []string
	}{
		{
			name: "a wrapper called through its package", helpers: []string{wrapper},
			handler:     callsLog,
			wantWrapper: []string{logName}, wantCalls: []string{logName},
		},
		{
			name: "a method wrapper", helpers: []string{helperHead +
				"func (s S) Log(ctx context.Context) *slog.Logger { l, _ := logctx.Lookup(ctx); return l }\n"},
			handler:     "package h\nfunc f(c C, s S) { _ = s.Log(c) }",
			wantWrapper: []string{logName}, wantCalls: []string{logName},
		},
		{
			name: "a wrapper nobody calls", helpers: []string{wrapper},
			handler: "package h\nfunc f(c C) { _ = other.Name(c) }", wantWrapper: []string{logName},
		},
		{
			name: "a wrapper of a wrapper", helpers: []string{
				wrapper, helperHead + "func Twice(ctx context.Context) *slog.Logger { return Log(ctx) }\n",
			},
			handler: calls(twice), wantWrapper: []string{logName, twice}, wantCalls: []string{twice},
		},
		{
			name: "a wrapper of a wrapper of a wrapper, in the other order of the files", helpers: []string{
				helperHead + "func Third(ctx context.Context) *slog.Logger { return pkg.Twice(ctx) }\n",
				helperHead + "func Twice(ctx context.Context) *slog.Logger { return Log(ctx) }\n",
				wrapper,
			},
			handler: calls("Third"), wantWrapper: []string{logName, "Third", twice}, wantCalls: []string{"Third"},
		},
		{
			name: "a wrapper that takes the request", helpers: []string{helperHead +
				"func FromReq(r *http.Request) *slog.Logger { return logctx.From(r.Context()) }\n"},
			handler: calls("FromReq"), wantWrapper: []string{"FromReq"}, wantCalls: []string{"FromReq"},
		},
		{
			name: "a wrapper without a parameter", helpers: []string{helperHead +
				"func Log() *slog.Logger { return logctx.From(nil) }\n"},
			handler:     "package h\nfunc f() { _ = helper.Log() }",
			wantWrapper: []string{logName}, wantCalls: []string{logName},
		},
		{
			name: "logctx.From as a value of a variable", helpers: []string{helperHead + "var AsValue = logctx.From\n"},
			handler: calls("AsValue"), wantWrapper: []string{"AsValue"}, wantCalls: []string{"AsValue"},
		},
		{
			name: "a variable bound to a wrapper", helpers: []string{wrapper, helperHead + "var Again = Log\n"},
			handler: calls("Again"), wantWrapper: []string{"Again", logName}, wantCalls: []string{"Again"},
		},
		{
			name: "a variable bound to a function literal", helpers: []string{helperHead +
				"var Lit = func(ctx context.Context) *slog.Logger { return logctx.From(ctx) }\n"},
			handler: calls("Lit"), wantWrapper: []string{"Lit"}, wantCalls: []string{"Lit"},
		},
		{
			name: "a struct that carries the logger", helpers: []string{helperHead +
				"func Boxed(ctx context.Context) Holder { return Holder{L: logctx.From(ctx)} }\n"},
			handler: calls(boxed), wantWrapper: []string{boxed}, wantCalls: []string{boxed},
		},
		{
			name: "a struct that carries the logger of a wrapper", helpers: []string{wrapper, helperHead +
				"func Boxed(ctx context.Context) *Holder { return &Holder{L: Log(ctx)} }\n"},
			handler: calls(boxed), wantWrapper: []string{boxed, logName}, wantCalls: []string{boxed},
		},
		{
			name: "a struct without a logger", helpers: []string{wrapper, helperHead +
				"func Make(ctx context.Context) Holder { return Holder{N: 1} }\n"},
			handler: calls("Make"), wantWrapper: []string{logName},
		},
		{
			name: "a function that returns no logger is no wrapper", helpers: []string{helperHead +
				"func Log(ctx context.Context) int { _ = logctx.From(ctx); return 1 }\n"},
			handler: callsLog,
		},
		{
			name: "a function that returns no logger and calls a wrapper", helpers: []string{wrapper, helperHead +
				"func Use(ctx context.Context) int { _ = Log(ctx); return 1 }\n"},
			handler: calls("Use"), wantWrapper: []string{logName},
		},
		{
			name:    "a variable bound to another name",
			helpers: []string{wrapper, helperHead + "var Other = errors.New\n"},
			handler: calls("Other"), wantWrapper: []string{logName},
		},
		{
			name: "logctx.With is no read", helpers: []string{helperHead +
				"func Log(ctx context.Context) *slog.Logger { _ = logctx.With(ctx, nil); return nil }\n"},
			handler: callsLog,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var funcs []loggerFunc

			for i, src := range tt.helpers {
				funcs = append(funcs, loggerFuncs(t, "helper"+strconv.Itoa(i)+".go", src)...)
			}

			wrappers := loggerWrappers(funcs)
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
// repository, that wraps logctx.From or logctx.Lookup: the wrapper hands the request code the default logger, as
// logctx.From does. Only requestlog.From may do it. The wrappers are a fixed point over the functions of the
// repository: one that returns a logger, whatever its parameters, or builds a struct in a composite literal, and
// reads logctx or calls a wrapper (a wrapper of a wrapper, a variable bound to logctx.From or to a wrapper, a
// function literal in a variable). Known limits: functions are matched by bare name (a wrapper named like an
// unrelated method flags its calls), and a struct that gets its logger in a statement apart from the composite
// literal (h := Holder{}; h.L = logctx.From(ctx)), through an interface or through a function value stored in a
// field is not found.
func TestRequestPathCallsNoLoggerWrapper(t *testing.T) {
	t.Parallel()

	var funcs []loggerFunc

	walkProductionFiles(t, repoRoot, func(path string) {
		if filepath.ToSlash(filepath.Dir(path)) != filepath.ToSlash(filepath.Join(repoRoot, requestlogDir)) {
			funcs = append(funcs, loggerFuncs(t, path, nil)...)
		}
	})

	wrappers := loggerWrappers(funcs)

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
