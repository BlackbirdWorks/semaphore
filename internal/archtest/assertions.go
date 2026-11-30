package archtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

// Allowed is one assertion to an interface that non-test code may keep. An entry matches every assertion of Type in
// the function Func of the file File, and the check fails when an entry matches none (a stale entry hides nothing).
type Allowed struct {
	// File is the path of the file, relative to the root of the module, with forward slashes.
	File string
	// Func is the enclosing function: "Name", "Type.Method", or "<package>" for a package-level declaration.
	Func string
	// Type is the asserted interface as [Finding.Type] prints it, for example "io.Closer".
	Type string
	// Group tells why the entry exists: [GroupKept] or a group that names the pull request that removes it.
	Group string
	// Reason is the one-line reason of the entry.
	Reason string
}

// GroupKept is the group of an assertion that a standard-library or third-party contract requires.
const GroupKept = "kept"

// Finding is one problem of [CheckAssertions].
type Finding struct {
	// File is where the assertion is, relative to the module root; empty for a stale entry.
	File string
	// Func is the enclosing function.
	Func string
	// Type is the asserted interface, with the package names of its parts: "io.Closer", "interface{Close() error}".
	Type string
	// Message is the text for the developer: what is wrong and what to do.
	Message string
	// Line is the line of the assertion; 0 for a stale entry.
	Line int
}

// String prints the finding as "file:line: message".
func (f Finding) String() string {
	if f.File == "" {
		return f.Message
	}

	return fmt.Sprintf("%s:%d: %s", f.File, f.Line, f.Message)
}

// ErrLoad is the failure to list or type-check the packages.
var ErrLoad = errors.New("archtest: cannot load the packages")

const (
	adviceInline = "an inline interface assertion hides an optional behaviour of the value. State the behaviour as a " +
		"method of the port (embed the no-op default type of the port for the implementations that have nothing to do), or " +
		"return it from the constructor, and forward it in every wrapper"
	advicePort = "a port is asserted to another interface, so a wrapper that forgets the capability loses it without a " +
		"build error. Add the capability to the port as a method (with an embeddable no-op default), and forward it in " +
		"every wrapper. Only an assertion that a standard-library or third-party API requires goes to the allow-list " +
		"of the archtest, with its reason"
)

// listedPackage is the part of `go list -json` that the check reads (the decoder matches the names of its keys
// without regard to case).
type listedPackage struct {
	Module *struct {
		Path string `json:"path"`
	} `json:"module"`
	ImportPath string   `json:"importPath"`
	Dir        string   `json:"dir"`
	Export     string   `json:"export"`
	GoFiles    []string `json:"goFiles"`
	DepOnly    bool     `json:"depOnly"`
}

// CheckAssertions type-checks the non-test, non-generated Go files of the module in dir (built with the build tags)
// and reports every type assertion and type switch case to an interface that is either inline
// (`x.(interface{ Close() error })`) or applied to a value whose static type is an interface declared in the module
// (a port), unless an entry of allow lists it. An entry that matches no assertion is reported too.
func CheckAssertions(ctx context.Context, dir string, tags []string, allow []Allowed) ([]Finding, error) {
	pkgs, err := list(ctx, dir, tags)
	if err != nil {
		return nil, err
	}

	exports := map[string]string{}
	modulePath := ""

	for i := range pkgs {
		exports[pkgs[i].ImportPath] = pkgs[i].Export

		if !pkgs[i].DepOnly && pkgs[i].Module != nil && modulePath == "" {
			modulePath = pkgs[i].Module.Path
		}
	}

	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLoad, err)
	}

	fset := token.NewFileSet()
	imp := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		file := exports[path]
		if file == "" {
			return nil, fmt.Errorf("%w: no export data for %s", ErrLoad, path)
		}

		return os.Open(file)
	})

	scan := &scanner{fset: fset, root: root, modulePath: modulePath, used: make([]int, len(allow)), allow: allow}

	for i := range pkgs {
		if pkgs[i].DepOnly {
			continue
		}

		err = scan.pkg(&pkgs[i], imp)
		if err != nil {
			return nil, err
		}
	}

	return scan.report(), nil
}

// list runs `go list` for every package of the module and for the export data of everything they import.
func list(ctx context.Context, dir string, tags []string) ([]listedPackage, error) {
	args := []string{"list", "-deps", "-export", "-json"}
	if len(tags) > 0 {
		args = append(args, "-tags="+strings.Join(tags, ","))
	}

	args = append(args, "./...")

	var stderr bytes.Buffer

	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = dir
	// one module, as in CI: a go.work file of the machine does not change what is checked
	cmd.Env = append(os.Environ(), "GOWORK=off")
	cmd.Stderr = &stderr

	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w: go list: %w: %s", ErrLoad, err, stderr.String())
	}

	var pkgs []listedPackage

	dec := json.NewDecoder(bytes.NewReader(out))

	for {
		var pkg listedPackage

		err = dec.Decode(&pkg)
		if errors.Is(err, io.EOF) {
			return pkgs, nil
		}

		if err != nil {
			return nil, fmt.Errorf("%w: go list output: %w", ErrLoad, err)
		}

		pkgs = append(pkgs, pkg)
	}
}

// scanner collects the findings of the packages.
type scanner struct {
	fset       *token.FileSet
	root       string
	modulePath string
	allow      []Allowed
	used       []int
	findings   []Finding
}

// pkg type-checks one package from its source and looks at its assertions.
func (s *scanner) pkg(pkg *listedPackage, imp types.Importer) error {
	var files []*ast.File

	for _, name := range pkg.GoFiles {
		file, err := parser.ParseFile(
			s.fset,
			filepath.Join(pkg.Dir, name),
			nil,
			parser.ParseComments|parser.SkipObjectResolution,
		)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrLoad, err)
		}

		files = append(files, file)
	}

	var typeErrs []error

	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
	conf := types.Config{Importer: imp, Error: func(err error) { typeErrs = append(typeErrs, err) }}

	// the errors are collected: a file of a package that does not type-check cannot be judged
	_, _ = conf.Check(pkg.ImportPath, s.fset, files, info)
	if len(typeErrs) > 0 {
		return fmt.Errorf("%w: %s: %w", ErrLoad, pkg.ImportPath, errors.Join(typeErrs...))
	}

	for _, file := range files {
		if ast.IsGenerated(file) {
			continue
		}

		for _, decl := range file.Decls {
			s.decl(file, decl, info)
		}
	}

	return nil
}

// decl looks at the assertions of one top-level declaration.
func (s *scanner) decl(file *ast.File, decl ast.Decl, info *types.Info) {
	name := "<package>"
	if fn, ok := decl.(*ast.FuncDecl); ok {
		name = funcName(fn)
	}

	rel, err := filepath.Rel(s.root, s.fset.Position(file.Pos()).Filename)
	if err != nil {
		rel = s.fset.Position(file.Pos()).Filename
	}

	rel = filepath.ToSlash(rel)

	ast.Inspect(decl, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.TypeAssertExpr:
			if node.Type != nil { // nil is the guard of a type switch
				s.assertion(rel, name, node.X, node.Type, info)
			}
		case *ast.TypeSwitchStmt:
			operand := switchOperand(node)
			for _, clause := range node.Body.List {
				cc, ok := clause.(*ast.CaseClause)
				if !ok {
					continue
				}

				for _, expr := range cc.List {
					s.assertion(rel, name, operand, expr, info)
				}
			}
		}

		return true
	})
}

// switchOperand is the value that a type switch looks at.
func switchOperand(sw *ast.TypeSwitchStmt) ast.Expr {
	var guard ast.Expr

	switch assign := sw.Assign.(type) {
	case *ast.ExprStmt:
		guard = assign.X
	case *ast.AssignStmt:
		guard = assign.Rhs[0]
	}

	if assert, ok := guard.(*ast.TypeAssertExpr); ok {
		return assert.X
	}

	return nil
}

// funcName is "Name" or "Type.Method".
func funcName(decl *ast.FuncDecl) string {
	if decl.Recv == nil || len(decl.Recv.List) == 0 {
		return decl.Name.Name
	}

	expr := decl.Recv.List[0].Type

	for {
		switch typ := expr.(type) {
		case *ast.StarExpr:
			expr = typ.X
		case *ast.IndexExpr:
			expr = typ.X
		case *ast.IndexListExpr:
			expr = typ.X
		case *ast.Ident:
			return typ.Name + "." + decl.Name.Name
		default:
			return decl.Name.Name
		}
	}
}

// assertion judges one assertion of target on the value operand.
func (s *scanner) assertion(file, function string, operand, target ast.Expr, info *types.Info) {
	known, ok := info.Types[target]
	if !ok || !known.IsType() || !isInterface(known.Type) {
		return
	}

	_, inline := target.(*ast.InterfaceType)

	port := ""
	if operand != nil {
		port = s.portName(info.Types[operand].Type)
	}

	if !inline && port == "" {
		return
	}

	typ := types.TypeString(known.Type, packageName)
	pos := s.fset.Position(target.Pos())

	idx := slices.IndexFunc(s.allow, func(entry Allowed) bool {
		return entry.File == file && entry.Func == function && entry.Type == typ
	})
	if idx >= 0 {
		s.used[idx]++

		return
	}

	msg := fmt.Sprintf("%s: %s", function, adviceInline)
	if !inline {
		msg = fmt.Sprintf("%s: %s is asserted to %s: %s", function, port, typ, advicePort)
	}

	s.findings = append(s.findings, Finding{File: file, Line: pos.Line, Func: function, Type: typ, Message: msg})
}

// portName is the name of the interface type t when it is declared in the module, or "".
func (s *scanner) portName(t types.Type) string {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || !isInterface(named) || named.Obj().Pkg() == nil {
		return ""
	}

	// a named empty interface is a name for "any value" (a decoded operand), not a port with capabilities
	if iface, isIface := named.Underlying().(*types.Interface); isIface && iface.NumMethods() == 0 {
		return ""
	}

	path := named.Obj().Pkg().Path()
	if path != s.modulePath && !strings.HasPrefix(path, s.modulePath+"/") {
		return ""
	}

	return types.TypeString(named, packageName)
}

// isInterface says whether t is an interface type (not a type parameter, whose underlying type is its constraint).
func isInterface(t types.Type) bool {
	if t == nil {
		return false
	}

	if _, isParam := types.Unalias(t).(*types.TypeParam); isParam {
		return false
	}

	_, ok := t.Underlying().(*types.Interface)

	return ok
}

// packageName qualifies a type with the name of its package.
func packageName(pkg *types.Package) string { return pkg.Name() }

// report is the findings in the order of the files, then the stale entries of the allow-list.
func (s *scanner) report() []Finding {
	out := slices.Clone(s.findings)

	slices.SortFunc(out, func(a, b Finding) int {
		if c := strings.Compare(a.File, b.File); c != 0 {
			return c
		}

		return a.Line - b.Line
	})

	for i, entry := range s.allow {
		if s.used[i] == 0 {
			out = append(out, Finding{
				Func: entry.Func,
				Type: entry.Type,
				Message: fmt.Sprintf(
					"stale allow-list entry: %s in %s of %s matches no assertion any more. Remove the entry",
					entry.Type,
					entry.Func,
					entry.File,
				),
			})
		}
	}

	return out
}
