package archtest

import (
	"bytes"
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// declared is what the syntactic scan knows of a package of the module: its name and the interface types it declares.
type declared struct {
	ifaces map[string]bool
	name   string
}

// remember keeps the module packages of a listing, so that the syntactic scan can read their declarations.
func (s *scanner) remember(pkgs []listedPackage) {
	for i := range pkgs {
		if pkgs[i].DepOnly || pkgs[i].Module == nil {
			continue
		}

		if known := s.pkgDirs[pkgs[i].ImportPath]; known != nil {
			known.GoFiles = append(known.GoFiles, pkgs[i].GoFiles...)

			continue
		}

		pkg := pkgs[i]
		s.pkgDirs[pkg.ImportPath] = &pkg
	}
}

// syntactic scans the files of a build that no earlier build saw without type information: the assertions to an inline
// interface, and to a type that is, by name, an interface of the module. The operand is not looked at (its type is
// unknown), so an assertion of a port to a standard-library interface in such a file is left to review.
func (s *scanner) syntactic(ctx context.Context, dir string, build Build) error {
	pkgs, err := list(ctx, dir, build, []string{"./..."}, nil)
	if err != nil {
		return err
	}

	s.remember(pkgs)

	for i := range pkgs {
		for _, name := range pkgs[i].GoFiles {
			path := filepath.Join(pkgs[i].Dir, name)
			if s.seen[path] {
				continue
			}

			s.seen[path] = true

			file, parseErr := parser.ParseFile(s.fset, path, nil, parser.SkipObjectResolution|parser.ParseComments)
			if parseErr != nil {
				return fmt.Errorf("%w: %w", ErrLoad, parseErr)
			}

			if ast.IsGenerated(file) {
				continue
			}

			imports := s.importNames(file)

			for _, decl := range file.Decls {
				s.decl(file, decl, func(rel, fn string, _, target ast.Expr) {
					s.syntacticAssertion(rel, fn, pkgs[i].ImportPath, imports, target)
				})
			}
		}
	}

	return nil
}

// importNames maps the local name of each import of the module in a file to its import path.
func (s *scanner) importNames(file *ast.File) map[string]string {
	names := map[string]string{}

	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || !s.inModule(path) {
			continue
		}

		if spec.Name != nil {
			names[spec.Name.Name] = path

			continue
		}

		if decl := s.declarations(path); decl != nil {
			names[decl.name] = path
		}
	}

	return names
}

func (s *scanner) inModule(path string) bool {
	return path == s.modulePath || strings.HasPrefix(path, s.modulePath+"/")
}

// declarations reads the interface types that a package of the module declares (in all its files of every build).
func (s *scanner) declarations(importPath string) *declared {
	if known, ok := s.ifaces[importPath]; ok {
		return known
	}

	pkg := s.pkgDirs[importPath]
	if pkg == nil {
		s.ifaces[importPath] = nil

		return nil
	}

	out := &declared{name: pkg.Name, ifaces: map[string]bool{}}
	s.ifaces[importPath] = out

	for _, name := range slices.Compact(slices.Sorted(slices.Values(pkg.GoFiles))) {
		path := filepath.Join(pkg.Dir, name)

		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			continue
		}

		maps.Copy(out.ifaces, interfaceNames(file))
	}

	return out
}

// interfaceNames are the names of the interface types that a file declares at the top level.
func interfaceNames(file *ast.File) map[string]bool {
	names := map[string]bool{}

	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.TYPE {
			continue
		}

		for _, spec := range gen.Specs {
			typeSpec, isType := spec.(*ast.TypeSpec)
			if !isType {
				continue
			}

			if _, isIface := typeSpec.Type.(*ast.InterfaceType); isIface {
				names[typeSpec.Name.Name] = true
			}
		}
	}

	return names
}

// syntacticAssertion flags one assertion target of a file that was not type-checked.
func (s *scanner) syntacticAssertion(file, function, importPath string, imports map[string]string, target ast.Expr) {
	target = ast.Unparen(target)

	var (
		typ string
		msg string
	)

	switch node := target.(type) {
	case *ast.InterfaceType:
		typ = interfaceString(node)
		msg = fmt.Sprintf("%s: %s", function, adviceInline)
	case *ast.Ident:
		own := s.declarations(importPath)
		if own == nil || !own.ifaces[node.Name] {
			return
		}

		typ = own.name + "." + node.Name
		msg = fmt.Sprintf("%s: %s is an interface of the module, asserted to in a file only another build sees: %s",
			function, typ, advicePort)
	case *ast.SelectorExpr:
		qualifier, ok := node.X.(*ast.Ident)
		if !ok {
			return
		}

		path := imports[qualifier.Name]
		decl := s.declarations(path)

		if decl == nil || !decl.ifaces[node.Sel.Name] {
			return
		}

		typ = decl.name + "." + node.Sel.Name
		msg = fmt.Sprintf("%s: %s is an interface of the module, asserted to in a file only another build sees: %s",
			function, typ, advicePort)
	default:
		return
	}

	pos := s.fset.Position(target.Pos())
	s.sites[fmt.Sprintf("%s:%d:%d", pos.Filename, pos.Line, pos.Column)] = site{
		file: file, function: function, typ: typ, message: msg, line: pos.Line, col: pos.Column,
	}
}

// interfaceString prints an inline interface like the type checker does: "interface{Close() error}".
func interfaceString(node *ast.InterfaceType) string {
	var parts []string

	for _, field := range node.Methods.List {
		var buf bytes.Buffer

		if len(field.Names) == 0 {
			_ = printer.Fprint(&buf, token.NewFileSet(), field.Type)
			parts = append(parts, buf.String())

			continue
		}

		_ = printer.Fprint(&buf, token.NewFileSet(), field.Type)
		parts = append(parts, field.Names[0].Name+strings.TrimPrefix(buf.String(), "func"))
	}

	return "interface{" + strings.Join(parts, "; ") + "}"
}
