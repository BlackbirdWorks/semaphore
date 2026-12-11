package apisurface

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Declarations returns the printed exported declarations of the production files of dir, sorted: signatures, types,
// exported fields and constants, with no bodies and no comments. Methods of unexported types are left out, and a type
// of another package is printed with its import path ("net/http".Request), not the alias of the file.
func Declarations(tb testing.TB, dir string) []string {
	tb.Helper()

	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	require.NoError(tb, err)

	var decls []string

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, parseErr := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		require.NoError(tb, parseErr)

		if !ast.FileExports(file) {
			continue
		}

		imports := importNames(file)

		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				if !receiverIsExported(fn) {
					continue
				}

				fn.Body = nil
			}

			qualify(decl, imports)

			var buf bytes.Buffer

			require.NoError(tb, printer.Fprint(&buf, fset, decl))
			decls = append(decls, buf.String())
		}
	}

	slices.Sort(decls)

	return decls
}

// receiverIsExported is false for a method of an unexported type: it is not part of the API.
func receiverIsExported(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return true
	}

	expr := fn.Recv.List[0].Type

	for {
		switch typ := expr.(type) {
		case *ast.StarExpr:
			expr = typ.X
		case *ast.IndexExpr:
			expr = typ.X
		case *ast.IndexListExpr:
			expr = typ.X
		case *ast.Ident:
			return typ.IsExported()
		default:
			return true
		}
	}
}

// importNames maps the name a file uses for each import to the import path.
func importNames(file *ast.File) map[string]string {
	names := map[string]string{}

	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}

		var name string

		if spec.Name != nil {
			name = spec.Name.Name
		} else {
			name = path[strings.LastIndex(path, "/")+1:]
			name = strings.TrimSuffix(name, versionSuffix(name))
		}

		names[name] = path
	}

	return names
}

// versionSuffix returns the ".v3" of "yaml.v3", the only form of a version in a package name used here.
func versionSuffix(name string) string {
	idx := strings.LastIndex(name, ".v")
	if idx < 0 {
		return ""
	}

	return name[idx:]
}

// qualify rewrites every pkg.Name of a foreign type or value in decl to "import/path".Name, so that the snapshot
// names the package and not the alias a file happens to use.
func qualify(decl ast.Decl, imports map[string]string) {
	ast.Inspect(decl, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		if ident, isIdent := sel.X.(*ast.Ident); isIdent {
			if path, known := imports[ident.Name]; known {
				ident.Name = strconv.Quote(path)
			}
		}

		return true
	})
}
