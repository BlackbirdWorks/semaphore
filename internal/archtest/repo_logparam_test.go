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

// loggerParamTypes names the methods of the interfaces and the function types of one declaration list that take a
// context and a logger: the contract of an implementation is the place where the parameter would come from.
func loggerParamTypes(decl ast.Decl, names map[string]string) []string {
	gen, ok := decl.(*ast.GenDecl)
	if !ok {
		return nil
	}

	var found []string

	for _, spec := range gen.Specs {
		typeSpec, isType := spec.(*ast.TypeSpec)
		if !isType {
			continue
		}

		switch typed := typeSpec.Type.(type) {
		case *ast.FuncType:
			if loggerAndContext(typed.Params, names) {
				found = append(found, typeSpec.Name.Name)
			}
		case *ast.InterfaceType:
			for _, method := range typed.Methods.List {
				sig, isFunc := method.Type.(*ast.FuncType)
				if isFunc && len(method.Names) > 0 && loggerAndContext(sig.Params, names) {
					found = append(found, typeSpec.Name.Name+"."+method.Names[0].Name)
				}
			}
		}
	}

	return found
}

// loggerParamFuncs names the functions and methods of one source that take a context and a logger, and the interface
// methods and function types that declare them.
func loggerParamFuncs(t *testing.T, path string, src any) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	names := importAliases(t, file)

	var found []string

	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && loggerAndContext(fn.Type.Params, names) {
			found = append(found, fn.Name.Name)
		}

		found = append(found, loggerParamTypes(decl, names)...)
	}

	return found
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
		{
			name: "an interface method",
			src:  "type I interface{ M(ctx context.Context, l *slog.Logger) }",
			want: []string{"I.M"},
		},
		{
			name: "a function type",
			src:  "type F func(ctx context.Context, l *slog.Logger)",
			want: []string{"F"},
		},
		{name: "an interface method with a context only", src: "type I interface{ M(ctx context.Context) }"},
		{name: "a logger with no context", src: "func A(l *slog.Logger) {}"},
		{name: "a context with no logger", src: "func A(ctx context.Context) {}"},
		{name: "a logger value is no pointer", src: "func A(ctx context.Context, l slog.Logger) {}"},
		{name: "a literal is not looked at", src: "var f = func(ctx context.Context, l *slog.Logger) {}"},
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
