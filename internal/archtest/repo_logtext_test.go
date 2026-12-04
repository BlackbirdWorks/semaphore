package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logCallNames are the methods of a logger and the constructors of an attribute of log/slog that take the data of a
// log line. A call of one of them in non-test code must pass an error as the error value, never as its text.
func logCallNames() []string {
	return []string{
		"Debug", "Info", "Warn", "Error", "DebugContext", "InfoContext", "WarnContext", "ErrorContext", "Log",
		"LogAttrs", "String", "Any",
	}
}

// errorTextArgs lists the arguments of the log calls of one file that are the text of an error: a call `x.Error()`,
// alone or inside a concatenation. The text of an error is not reduced by the log handler (it reduces the URLs of an
// error value, see pkgs/slogkit), so a URL with a secret in it would reach the log. Without type information the check
// is by shape: a call of a method named Error with no argument, as an argument of a call of a log method.
func errorTextArgs(t *testing.T, path string, src any) []string {
	t.Helper()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	var found []string

	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}

		sel, isSel := call.Fun.(*ast.SelectorExpr)
		if !isSel || !slices.Contains(logCallNames(), sel.Sel.Name) {
			return true
		}

		for _, arg := range call.Args {
			if containsErrorText(arg) {
				found = append(found, fmt.Sprintf("%s: %s", fset.Position(arg.Pos()), sel.Sel.Name))
			}
		}

		return true
	})

	return found
}

// containsErrorText tells if expr is a call x.Error() or a concatenation that has one.
func containsErrorText(expr ast.Expr) bool {
	switch typed := expr.(type) {
	case *ast.CallExpr:
		sel, ok := typed.Fun.(*ast.SelectorExpr)

		return ok && sel.Sel.Name == "Error" && len(typed.Args) == 0
	case *ast.BinaryExpr:
		return typed.Op == token.ADD && (containsErrorText(typed.X) || containsErrorText(typed.Y))
	case *ast.ParenExpr:
		return containsErrorText(typed.X)
	}

	return false
}

func TestErrorTextArgs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want int
	}{
		{
			name: "an attribute of the text",
			src:  `logger.LogAttrs(ctx, 0, "m", slog.String("error", err.Error()))`, want: 1,
		},
		{name: "a message with the text", src: `logger.Warn("failed: " + err.Error())`, want: 1},
		{name: "the error value", src: `logger.LogAttrs(ctx, 0, "m", slogkit.Err(err))`, want: 0},
		{name: "a call that is not a log call", src: `build("x", err.Error())`, want: 0},
		{name: "a method with arguments", src: `logger.Info("m", slog.String("k", x.Error(1)))`, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := "package p\nfunc f() {\n" + tt.src + "\n}\n"
			assert.Len(t, errorTextArgs(t, "x.go", src), tt.want)
		})
	}
}

// TestLogCalls_NoErrorText fails when non-test code passes the text of an error to a log call: pass the error value
// (slogkit.Err), so that the handler reduces the URLs in it. There is no allow-list. Blind spots: `msg := err.Error()`
// first and the variable passed later, and `fmt.Sprintf("%v", err)`.
func TestLogCalls_NoErrorText(t *testing.T) {
	t.Parallel()

	var problems []string

	err := filepath.WalkDir(repoRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		name := entry.Name()
		if entry.IsDir() {
			if (strings.HasPrefix(name, ".") && path != repoRoot) || name == dirNodeModules || name == "testdata" {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go") {
			problems = append(problems, errorTextArgs(t, path, nil)...)
		}

		return nil
	})
	require.NoError(t, err)

	for _, problem := range problems {
		assert.Fail(t, problem, "log the error value (slogkit.Err), not its text")
	}
}
