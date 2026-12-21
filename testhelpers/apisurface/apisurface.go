package apisurface

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/build"
	"go/constant"
	"go/parser"
	"go/printer"
	"go/token"
	"go/types"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers"
)

// nameImporter stands in for every imported package with an empty one that has the right name, which is all the
// type check needs to resolve the name a file gives to an import.
type nameImporter struct {
	cache map[string]*types.Package
	dir   string
}

// hiddenTypes are the unexported types of a package, and which of them an exported function hands out.
type hiddenTypes struct {
	handedOut map[string]bool
}

// Declarations returns the printed exported declarations of the production files of dir, sorted: signatures, types,
// exported fields and constants, with no bodies and no comments.
//
// The files are the ones a build for linux/amd64 without extra tags and without cgo compiles, whatever the system the
// test runs on, so the output is the same everywhere: a file with a "//go:build ignore" line or a "_windows.go"
// suffix is not part of it. The package is type-checked with the packages it imports stood in by empty ones that
// carry only their name, so that:
//
//   - a constant is printed with its type and its value ("MaxCursorLen int = 1024"), whatever the expression is
//     written as, an iota block or a computation over unexported constants;
//   - a type of another package is printed with its import path ("net/http".Request), found by what the file
//     resolves the name to: a renamed import, a "/v5" path or a "go-" prefix make no difference;
//   - the exported methods of an unexported type that an exported function returns are printed, as a caller can call
//     them; the methods of other unexported types are left out.
//
// A constant that cannot be evaluated without the imported package (a value of "time.Second") is printed as written.
func Declarations(tb testing.TB, dir string) []string {
	tb.Helper()

	abs, err := filepath.Abs(dir)
	require.NoError(tb, err)

	fset := token.NewFileSet()
	names := goFiles(tb, abs)

	checked := parse(tb, fset, abs, names)
	info := &types.Info{Uses: map[*ast.Ident]types.Object{}}
	conf := types.Config{
		Importer:         &nameImporter{dir: abs, cache: map[string]*types.Package{}},
		Error:            func(error) {},
		FakeImportC:      true,
		IgnoreFuncBodies: true,
	}

	pkg, err2 := conf.Check("p", fset, checked, info)
	testhelpers.LogError(tb, err2)

	imports := map[string]string{}

	for ident, obj := range info.Uses {
		if pkgName, ok := obj.(*types.PkgName); ok {
			imports[position(fset, ident.Pos())] = pkgName.Imported().Path()
		}
	}

	files := parse(tb, fset, abs, names)
	hidden := reachable(files)

	var decls []string

	for _, file := range files {
		if !ast.FileExports(file) {
			continue
		}

		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				if !hidden.keep(fn) {
					continue
				}

				fn.Body = nil
			}

			valueOfConstants(decl, pkg)
			qualify(decl, fset, imports)

			var buf bytes.Buffer

			require.NoError(tb, printer.Fprint(&buf, fset, decl))
			decls = append(decls, buf.String())
		}
	}

	slices.Sort(decls)

	return decls
}

// Packages returns the directories under root, relative to it and in slash form ("." for root itself), that hold a
// production file of the build of [Declarations], sorted. Directories named "internal" or "testdata" are not looked
// into: what they hold cannot be imported by a user of the module.
func Packages(tb testing.TB, root string) []string {
	tb.Helper()

	var dirs []string

	require.NoError(tb, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			return nil
		}

		if path != root && (entry.Name() == "internal" || entry.Name() == "testdata") {
			return filepath.SkipDir
		}

		if len(goFiles(tb, path)) > 0 {
			rel, relErr := filepath.Rel(root, path)
			if relErr != nil {
				return fmt.Errorf("relative path of %q: %w", path, relErr)
			}

			dirs = append(dirs, filepath.ToSlash(rel))
		}

		return nil
	}))

	slices.Sort(dirs)

	return dirs
}

// goFiles returns the names of the production files of dir that the build of [Declarations] compiles.
func goFiles(tb testing.TB, dir string) []string {
	tb.Helper()

	ctxt := build.Default
	ctxt.GOOS = "linux"
	ctxt.GOARCH = "amd64"
	ctxt.CgoEnabled = false
	ctxt.BuildTags = nil

	entries, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(tb, err)

	var names []string

	for _, entry := range entries {
		name := filepath.Base(entry)
		if strings.HasSuffix(name, "_test.go") {
			continue
		}

		ok, matchErr := ctxt.MatchFile(dir, name)
		require.NoError(tb, matchErr)

		if ok {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	return names
}

// parse reads the files names of dir; it is called twice, because the printing trims its tree in place.
func parse(tb testing.TB, fset *token.FileSet, dir string, names []string) []*ast.File {
	tb.Helper()

	files := make([]*ast.File, 0, len(names))

	for _, name := range names {
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		require.NoError(tb, err)

		files = append(files, file)
	}

	return files
}

// position names a place of a file so that the same place of a second parse of it is the same key.
func position(fset *token.FileSet, pos token.Pos) string {
	where := fset.Position(pos)

	return where.Filename + ":" + strconv.Itoa(where.Offset)
}

func (imp *nameImporter) Import(path string) (*types.Package, error) {
	if pkg, ok := imp.cache[path]; ok {
		return pkg, nil
	}

	found, err := build.Default.Import(path, imp.dir, 0)
	if err != nil {
		return nil, fmt.Errorf("import %q: %w", path, err)
	}

	pkg := types.NewPackage(path, found.Name)
	pkg.MarkComplete()
	imp.cache[path] = pkg

	return pkg, nil
}

// keep tells whether fn is part of the API: a function, a method of an exported type, or a method of an unexported
// type that a function of the API returns.
func (h hiddenTypes) keep(fn *ast.FuncDecl) bool {
	name, ok := receiverName(fn)
	if !ok {
		return true
	}

	return ast.IsExported(name) || h.handedOut[name]
}

// reachable finds the unexported types that functions of the API return, directly or through a method of such a type.
func reachable(files []*ast.File) hiddenTypes {
	declared := unexportedTypes(files)
	hidden := hiddenTypes{handedOut: map[string]bool{}}

	for handOut(files, declared, hidden) {
	}

	return hidden
}

// handOut adds to hidden the unexported types that the functions of the API return and that it does not hold yet; it
// tells whether it added one.
func handOut(files []*ast.File, declared map[string]bool, hidden hiddenTypes) bool {
	added := false

	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !fn.Name.IsExported() || !hidden.keep(fn) || fn.Type.Results == nil {
				continue
			}

			for _, name := range typeNames(fn.Type.Results) {
				if declared[name] && !hidden.handedOut[name] {
					hidden.handedOut[name] = true
					added = true
				}
			}
		}
	}

	return added
}

// unexportedTypes are the names of the unexported types the files declare.
func unexportedTypes(files []*ast.File) map[string]bool {
	declared := map[string]bool{}

	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}

			for _, spec := range gen.Specs {
				if typeSpec, isType := spec.(*ast.TypeSpec); isType && !typeSpec.Name.IsExported() {
					declared[typeSpec.Name.Name] = true
				}
			}
		}
	}

	return declared
}

// typeNames are the identifiers in node.
func typeNames(node ast.Node) []string {
	var names []string

	ast.Inspect(node, func(inner ast.Node) bool {
		if ident, ok := inner.(*ast.Ident); ok {
			names = append(names, ident.Name)
		}

		return true
	})

	return names
}

// receiverName returns the type name of the receiver of a method, and false for a function.
func receiverName(fn *ast.FuncDecl) (string, bool) {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return "", false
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
			return typ.Name, true
		default:
			return "", false
		}
	}
}

// valueOfConstants rewrites every constant of a const declaration to "Name Type = value", the value the compiler
// computes, so that an iota block, an implicit repetition or a computation shows what it is.
func valueOfConstants(decl ast.Decl, pkg *types.Package) {
	gen, ok := decl.(*ast.GenDecl)
	if !ok || gen.Tok != token.CONST || pkg == nil {
		return
	}

	for _, spec := range gen.Specs {
		valueSpec, isValue := spec.(*ast.ValueSpec)
		if !isValue {
			continue
		}

		values := make([]ast.Expr, 0, len(valueSpec.Names))

		var typ ast.Expr

		for _, name := range valueSpec.Names {
			value, constType, known := constantOf(pkg, name.Name)
			if !known {
				values = nil

				break
			}

			values = append(values, value)

			if constType != nil {
				typ = constType
			}
		}

		if values != nil {
			valueSpec.Type = typ
			valueSpec.Values = values
		}
	}
}

// constantOf returns the value of the constant name of pkg and its type, nil for an untyped one; false when the
// compiler could not compute it (a value of an imported package, which is only a stand-in here).
func constantOf(pkg *types.Package, name string) (ast.Expr, ast.Expr, bool) {
	obj, ok := pkg.Scope().Lookup(name).(*types.Const)
	if !ok || obj.Val().Kind() == constant.Unknown || strings.Contains(obj.Type().String(), "invalid") {
		return nil, nil, false
	}

	value := &ast.BasicLit{Kind: token.STRING, Value: obj.Val().ExactString()}

	if basic, isBasic := obj.Type().(*types.Basic); isBasic && basic.Info()&types.IsUntyped != 0 {
		return value, nil, true
	}

	named := types.TypeString(obj.Type(), func(other *types.Package) string {
		if other == pkg {
			return ""
		}

		return strconv.Quote(other.Path())
	})

	return value, ast.NewIdent(named), true
}

// qualify rewrites every pkg.Name of a foreign type or value in decl to "import/path".Name, so that the snapshot
// names the package and not the alias a file happens to use.
func qualify(decl ast.Decl, fset *token.FileSet, imports map[string]string) {
	ast.Inspect(decl, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		if ident, isIdent := sel.X.(*ast.Ident); isIdent {
			if path, known := imports[position(fset, ident.Pos())]; known {
				ident.Name = strconv.Quote(path)
			}
		}

		return true
	})
}
