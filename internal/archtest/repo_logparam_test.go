package archtest_test

import (
	"fmt"
	"go/ast"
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

// logctxDir is the package that carries the logger in a context: its With takes both by definition.
const logctxDir = "pkgs/logctx"

// importAliases maps the import paths of a file to the names the file uses for them.
func importAliases(t *testing.T, file *ast.File) map[string]string {
	t.Helper()

	names := map[string]string{}

	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		require.NoError(t, err)

		name := filepath.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}

		names[importPath] = name
	}

	return names
}

// loggerAndContext tells whether the parameters of a function include a [context.Context] and a [*slog.Logger].
func loggerAndContext(params *ast.FieldList, names map[string]string) bool {
	if params == nil {
		return false
	}

	hasCtx, hasLogger := false, false

	for _, field := range params.List {
		if star, ok := field.Type.(*ast.StarExpr); ok {
			hasLogger = hasLogger || isSelector(star.X, names["log/slog"], "Logger")

			continue
		}

		hasCtx = hasCtx || isSelector(field.Type, names["context"], "Context")
	}

	return hasCtx && hasLogger
}

// isSelector tells whether expr is pkg.name.
func isSelector(expr ast.Expr, pkg, name string) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || pkg == "" || sel.Sel.Name != name {
		return false
	}

	ident, ok := sel.X.(*ast.Ident)

	return ok && ident.Name == pkg
}

// loggerParamFuncs names the functions and methods of one source that take a context and a logger, and the function
// types (an interface method, a declared function type, a field or a parameter of function type) that do.
func loggerParamFuncs(t *testing.T, path string, src any) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	names := importAliases(t, file)

	var found []string

	// the function types that belong to a declared function or to a literal are not looked at again below
	skip := map[*ast.FuncType]bool{}

	for _, decl := range file.Decls {
		funcDecl, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}

		skip[funcDecl.Type] = true

		if loggerAndContext(funcDecl.Type.Params, names) {
			found = append(found, funcDecl.Name.Name)
		}
	}

	ast.Inspect(file, func(node ast.Node) bool {
		if lit, isLit := node.(*ast.FuncLit); isLit {
			skip[lit.Type] = true
		}

		return true
	})

	ast.Inspect(file, func(node ast.Node) bool {
		found = append(found, loggerParamTypes(node, names, skip)...)

		return true
	})

	return found
}

// loggerParamTypes names the declaration of node when it is a function type with a context and a logger: a type
// declared as one, or a field (an interface method, a struct field, a parameter) of function type.
func loggerParamTypes(node ast.Node, names map[string]string, skip map[*ast.FuncType]bool) []string {
	switch typed := node.(type) {
	case *ast.TypeSpec:
		if sig, ok := typed.Type.(*ast.FuncType); ok && !skip[sig] && loggerAndContext(sig.Params, names) {
			skip[sig] = true

			return []string{typed.Name.Name}
		}
	case *ast.Field:
		sig, ok := typed.Type.(*ast.FuncType)
		if !ok || skip[sig] || !loggerAndContext(sig.Params, names) {
			return nil
		}

		skip[sig] = true

		out := make([]string, 0, len(typed.Names))
		for _, name := range typed.Names {
			out = append(out, name.Name)
		}

		return out
	}

	return nil
}

// TestLoggerParam_Detects pins what the repository check sees.
func TestLoggerParam_Detects(t *testing.T) {
	t.Parallel()

	const header = "package p\nimport (\n\"context\"\n\"log/slog\"\n)\n"

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{name: "both", src: "func A(ctx context.Context, l *slog.Logger) {}", want: []string{"A"}},
		{
			name: "a method",
			src:  "type T struct{}\nfunc (T) M(l *slog.Logger, n int, ctx context.Context) {}",
			want: []string{"M"},
		},
		{name: "a logger with no context", src: "func A(l *slog.Logger) {}"},
		{name: "a context with no logger", src: "func A(ctx context.Context) {}"},
		{name: "a logger value is no pointer", src: "func A(ctx context.Context, l slog.Logger) {}"},
		{name: "a literal is not looked at", src: "var f = func(ctx context.Context, l *slog.Logger) {}"},
		{
			name: "an interface method",
			src:  "type I interface{ Run(ctx context.Context, l *slog.Logger) }",
			want: []string{"Run"},
		},
		{name: "a declared function type", src: "type F func(context.Context, *slog.Logger)", want: []string{"F"}},
		{
			name: "a field of function type",
			src:  "type S struct{ hook func(ctx context.Context, l *slog.Logger) }",
			want: []string{"hook"},
		},
		{
			name: "a parameter of function type",
			src:  "func A(cb func(ctx context.Context, l *slog.Logger)) {}",
			want: []string{"cb"},
		},
		{name: "an interface method with a context only", src: "type I interface{ Run(ctx context.Context) }"},
		{name: "no parameters", src: "func A() {}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, loggerParamFuncs(t, "p.go", header+tt.src))
		})
	}
}

// TestLoggerParam_Repository fails when a function of non-test code takes a context and a *slog.Logger: a function
// that takes a context pulls the logger from it (pkgs/logctx), put there once by the request middleware or by the
// component that runs the process. A component keeps the logger it was built with in its own field. A function
// literal that a library calls back with both (the record function of the access log) is not a declared function and
// is not looked at.
func TestLoggerParam_Repository(t *testing.T) {
	t.Parallel()

	root := "../.."

	var problems []string

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return fmt.Errorf("rel: %w", relErr)
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			skipped := (strings.HasPrefix(entry.Name(), ".") && rel != ".") || entry.Name() == dirNodeModules ||
				rel == logctxDir
			if skipped {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			for _, name := range loggerParamFuncs(t, path, nil) {
				problems = append(problems, rel+": "+name+" takes a context and a *slog.Logger: use logctx.From(ctx)")
			}
		}

		return nil
	})
	require.NoError(t, err)

	slices.Sort(problems)

	for _, problem := range problems {
		assert.Fail(t, problem)
	}
}
