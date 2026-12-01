package api_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSource_RoutesAreRecorded checks that every route of a listener is registered through the one method that
// records it: nothing else of the package reads the mux of a route set or creates a mux. A route added any other way
// would escape the guard of the listener split (TestServer_ListenerRoutes).
func TestSource_RoutesAreRecorded(t *testing.T) {
	t.Parallel()

	// the functions that may touch the mux: the constructor and the methods of the route set that wrap it.
	allowed := map[string]bool{"newRouteSet": true, "Handle": true, "ServeHTTP": true}

	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	var found []string

	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}

		src, readErr := os.ReadFile(name)
		require.NoError(t, readErr)

		fset := token.NewFileSet()
		file, parseErr := parser.ParseFile(fset, name, src, 0)
		require.NoError(t, parseErr)

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || allowed[fn.Name.Name] {
				continue
			}

			ast.Inspect(fn.Body, func(n ast.Node) bool {
				sel, isSel := n.(*ast.SelectorExpr)
				if !isSel {
					return true
				}

				if sel.Sel.Name == "mux" || sel.Sel.Name == "NewServeMux" {
					found = append(found, fset.Position(sel.Pos()).String()+" "+sel.Sel.Name)
				}

				return true
			})
		}
	}

	assert.Empty(t, found, "register the route with routeSet.Handle: it records the route of the listener")
}
