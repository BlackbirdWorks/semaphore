package archtest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Allowed is one place that non-test code may assert to an interface. An entry matches the assertions of Type in the
// function Func of the file File, as many as Count says. The check fails when there are more (a new assertion slipped
// in: the extra sites are reported) and when there are fewer (lower the count, or remove the entry when it is 0).
type Allowed struct {
	// File is the path of the file, relative to the root of the module, with forward slashes.
	File string
	// Func is the enclosing function: "Name", "Type.Method", or "<package>" for a package-level declaration.
	Func string
	// Type is the asserted interface as [Finding.Type] prints it, for example "io.Closer".
	Type string
	// Group tells why the entry exists: [GroupKept].
	Group string
	// Reason is the one-line reason of the entry.
	Reason string
	// Count is the number of assertions of Type in Func that the entry allows; 0 means 1.
	Count int
}

// want is the number of sites that the entry allows.
func (a *Allowed) want() int {
	if a.Count <= 0 {
		return 1
	}

	return a.Count
}

// Build is one way of building the module: the operating system and the build tags of a scan.
type Build struct {
	// GOOS is the target operating system; empty is the one of the machine.
	GOOS string
	// GOARCH is the target architecture; empty is the one of the machine.
	GOARCH string
	// Tags are the build tags.
	Tags []string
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

// allPackages is the pattern of every package of the module.
const allPackages = "./..."

// ErrLoad is the failure to list or type-check the packages.
var ErrLoad = errors.New("archtest: cannot load the packages")

const (
	adviceInline = "an inline interface assertion hides an optional behaviour of the value. State the behaviour as a " +
		"method of the port (embed the no-op default type of the port for the implementations that have nothing to do), or " +
		"return it from the constructor, and forward it in every wrapper"
	adviceAny = "a value of type any is asserted to an interface of the module, so the capability is found by its shape " +
		"and a wrapper that forgets it loses it without a build error. State the capability in the port, or return it " +
		"from the constructor as a typed value (see segment.StoreCapabilities), and pass that value instead of any"
	advicePort = "a port is asserted to another interface, so a wrapper that forgets the capability loses it without a " +
		"build error. Add the capability to the port as a method (with an embeddable no-op default), and forward it in " +
		"every wrapper. Only an assertion that a standard-library or third-party API requires goes to the allow-list " +
		"of the archtest, with its reason"
)

// listedPackage is the part of `go list -json` that the check reads (the decoder matches the names of its keys
// without regard to case).
type listedPackage struct {
	Module *struct {
		Path      string `json:"path"`
		GoVersion string `json:"goVersion"`
	} `json:"module"`
	ImportPath   string            `json:"importPath"`
	Name         string            `json:"name"`
	Dir          string            `json:"dir"`
	ImportMap    map[string]string `json:"importMap"`
	Imports      []string          `json:"imports"`
	GoFiles      []string          `json:"goFiles"`
	TestGoFiles  []string          `json:"testGoFiles"`
	XTestGoFiles []string          `json:"xTestGoFiles"`
	DepOnly      bool              `json:"depOnly"`
}

// site is one assertion that the rule flags, before the allow-list judges it.
type site struct {
	file     string
	function string
	typ      string
	message  string
	line     int
	col      int
}

// scanner collects the findings of the packages.
type scanner struct {
	fset *token.FileSet
	// sites are the assertions that the rule flags, by position.
	sites map[string]site
	seen  map[string]bool
	// pkgDirs are the files of each package of the module by import path, over all builds, for the syntactic scan.
	pkgDirs map[string]*listedPackage
	// ifaces caches, by import path, the interface types a package declares and its package name.
	ifaces map[string]*declared
	// ctxLocals are the local variables that a short declaration sets from the result of context.Value.
	ctxLocals  map[types.Object]bool
	root       string
	modulePath string
	allow      []Allowed
}

// CheckAssertions type-checks the non-test, non-generated Go files of the module in dir and reports every type
// assertion and type switch case to an interface that is either inline (`x.(interface{ Close() error })`) or applied
// to a value whose static type is an interface declared in the module (a port; also through a conversion to `any`, or
// through a type parameter that a port constrains), unless an entry of allow lists it.
//
// The first build is scanned in full, with type information. Each later build only parses the files that no earlier
// build saw (a file behind a build tag or an operating system) and flags the assertions whose asserted type is an
// inline interface or a name that resolves to an interface declared in the module. Nothing is compiled for those
// builds: they cost one `go list` each. A site that several builds see is reported once.
func CheckAssertions(ctx context.Context, dir string, builds []Build, allow []Allowed) ([]Finding, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLoad, err)
	}

	scan := &scanner{
		fset:    token.NewFileSet(),
		root:    root,
		allow:   allow,
		sites:   map[string]site{},
		seen:    map[string]bool{},
		pkgDirs: map[string]*listedPackage{},
		ifaces:  map[string]*declared{},

		ctxLocals: map[types.Object]bool{},
	}

	for i, build := range builds {
		if i > 0 {
			err = scan.syntactic(ctx, dir, build)
			if err != nil {
				return nil, err
			}

			continue
		}

		pkgs, listErr := list(ctx, dir, build, []string{allPackages}, []string{"-deps"})
		if listErr != nil {
			return nil, listErr
		}

		scan.remember(pkgs)

		err = scan.build(pkgs)
		if err != nil {
			return nil, err
		}
	}

	return scan.report(), nil
}

// list runs `go list` for the patterns; with the flag `-deps` it also lists everything they import, dependencies
// first. Nothing is compiled: `go list` without `-export` only reads the sources.
func list(ctx context.Context, dir string, build Build, patterns, extra []string) ([]listedPackage, error) {
	args := append([]string{"list", "-json"}, extra...)
	if len(build.Tags) > 0 {
		args = append(args, "-tags="+strings.Join(build.Tags, ","))
	}

	args = append(args, patterns...)

	var stderr bytes.Buffer

	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = dir
	// one module, as in CI: a go.work file of the machine does not change what is checked
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if build.GOOS != "" {
		cmd.Env = append(cmd.Env, "GOOS="+build.GOOS)
	}

	if build.GOARCH != "" {
		cmd.Env = append(cmd.Env, "GOARCH="+build.GOARCH)
	}

	// no cgo: the packages are read from source, and the pure Go files of the standard library are enough (the module has
	// no cgo file). It also makes the result the same on a machine that sets CGO_ENABLED=1.
	// Also no inherited flags: GOFLAGS=-race would add the race tag to every listing and change what each build sees.
	cmd.Env = append(cmd.Env, "CGO_ENABLED=0", "GOFLAGS=")

	cmd.Stderr = &stderr

	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w: go list: %w: %s", ErrLoad, err, stderr.String())
	}

	var pkgs []listedPackage

	dec := jsontext.NewDecoder(bytes.NewReader(out), jsonkit.Lenient())

	for {
		var pkg listedPackage

		err = jsonv2.UnmarshalDecode(dec, &pkg, jsonkit.Lenient())
		if errors.Is(err, io.EOF) {
			return pkgs, nil
		}

		if err != nil {
			return nil, fmt.Errorf("%w: go list output: %w", ErrLoad, err)
		}

		pkgs = append(pkgs, pkg)
	}
}

// judgeFunc judges one assertion: the file, the function, the operand (nil in a switch without one), the target.
type judgeFunc func(file, function string, operand, target ast.Expr)

// decl looks at the assertions of one top-level declaration.
func (s *scanner) decl(file *ast.File, decl ast.Decl, judge judgeFunc) {
	name := "<package>"
	if fn, ok := decl.(*ast.FuncDecl); ok {
		name = funcName(fn)
	}

	rel, err := filepath.Rel(s.root, s.position(file.Pos()).Filename)
	if err != nil {
		rel = s.position(file.Pos()).Filename
	}

	rel = filepath.ToSlash(rel)

	ast.Inspect(decl, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.TypeAssertExpr:
			if node.Type != nil { // nil is the guard of a type switch
				judge(rel, name, node.X, node.Type)
			}
		case *ast.TypeSwitchStmt:
			operand := switchOperand(node)
			for _, clause := range node.Body.List {
				cc, ok := clause.(*ast.CaseClause)
				if !ok {
					continue
				}

				for _, expr := range cc.List {
					judge(rel, name, operand, expr)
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
	if !ok || !known.IsType() {
		return
	}

	// a type parameter may stand for an interface: it is judged by the operand alone
	param := isTypeParam(known.Type)
	if !param && !isInterface(known.Type) {
		return
	}

	_, inline := ast.Unparen(target).(*ast.InterfaceType)
	port := s.operandPort(operand, info)

	discovery := !inline && port == "" && !param && s.discovers(known.Type, operand, info)

	if !inline && port == "" && !discovery {
		return
	}

	typ := types.TypeString(known.Type, packageName)
	pos := s.position(target.Pos())

	if inline {
		port = "" // an inline interface is reported as such, whatever the operand is
	}

	msg := findingMessage(function, port, typ, discovery)

	s.sites[fmt.Sprintf("%s:%d:%d", pos.Filename, pos.Line, pos.Column)] = site{
		file: file, function: function, typ: typ, message: msg, line: pos.Line, col: pos.Column,
	}
}

// findingMessage is the text for the developer: an inline interface, a port asserted to another interface, or any
// asserted to an interface of the module (discovery).
func findingMessage(function, port, typ string, discovery bool) string {
	switch {
	case discovery:
		return fmt.Sprintf("%s: any is asserted to %s: %s", function, typ, adviceAny)
	case port != "":
		return fmt.Sprintf("%s: %s is asserted to %s: %s", function, port, typ, advicePort)
	}

	return fmt.Sprintf("%s: %s", function, adviceInline)
}

// operandPort is the name of the port that the operand of an assertion holds, or "". It looks through parentheses and
// through a conversion to the empty interface (`any(port).(io.Closer)`), and takes the constraint of a type parameter.
func (s *scanner) operandPort(operand ast.Expr, info *types.Info) string {
	if operand == nil {
		return ""
	}

	expr := ast.Unparen(operand)

	for {
		call, ok := expr.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			break
		}

		fun, known := info.Types[call.Fun]
		if !known || !fun.IsType() || !isEmptyInterface(fun.Type) {
			break
		}

		expr = ast.Unparen(call.Args[0])
	}

	typ := info.Types[expr].Type
	if param, ok := types.Unalias(typ).(*types.TypeParam); ok {
		typ = param.Constraint()
	}

	if name := s.portName(typ); name != "" {
		return name
	}

	return s.embeddedPort(typ)
}

// discovers says whether an assertion to target is capability discovery on any: the operand is an empty interface and
// the target is an interface of the module. The result of a call of Value of a [context.Context] is exempt by rule: a
// context carries what its owner put there, nothing was typed to state it.
func (s *scanner) discovers(target types.Type, operand ast.Expr, info *types.Info) bool {
	if operand == nil || s.portName(target) == "" || isContextValue(operand, info) || s.isContextLocal(operand, info) {
		return false
	}

	known, ok := info.Types[ast.Unparen(operand)]

	return ok && known.Type != nil && isEmptyInterface(known.Type)
}

// noteContextLocals remembers the variables of the file that are declared as `v := ctx.Value(key)` and are assigned
// nowhere else, in the function or in a closure of it: a variable that is assigned again may hold anything.
func (s *scanner) noteContextLocals(file *ast.File, info *types.Info) {
	assigns := map[types.Object]int{}
	declared := map[types.Object]bool{}

	ast.Inspect(file, func(n ast.Node) bool {
		if assign, ok := n.(*ast.AssignStmt); ok {
			countAssigned(assign, info, assigns)

			if obj := contextValueDefinition(assign, info); obj != nil {
				declared[obj] = true
			}
		}

		return true
	})

	for obj := range declared {
		if assigns[obj] == 1 {
			s.ctxLocals[obj] = true
		}
	}
}

// countAssigned adds one for each variable that the statement assigns or declares.
func countAssigned(assign *ast.AssignStmt, info *types.Info, assigns map[types.Object]int) {
	for _, lhs := range assign.Lhs {
		ident, ok := lhs.(*ast.Ident)
		if !ok {
			continue
		}

		obj := info.Defs[ident]
		if obj == nil {
			obj = info.Uses[ident]
		}

		if obj != nil {
			assigns[obj]++
		}
	}
}

// contextValueDefinition returns the variable that the statement declares as `v := ctx.Value(key)`, or nil.
func contextValueDefinition(assign *ast.AssignStmt, info *types.Info) types.Object {
	if assign.Tok != token.DEFINE || len(assign.Lhs) != 1 || len(assign.Rhs) != 1 ||
		!isContextValue(assign.Rhs[0], info) {
		return nil
	}

	if ident, ok := assign.Lhs[0].(*ast.Ident); ok {
		return info.Defs[ident]
	}

	return nil
}

// isContextLocal says whether the operand is a variable that holds the result of context.Value.
func (s *scanner) isContextLocal(operand ast.Expr, info *types.Info) bool {
	ident, ok := ast.Unparen(operand).(*ast.Ident)

	return ok && s.ctxLocals[info.Uses[ident]]
}

// isContextValue says whether the operand is a call of the method Value of a [context.Context].
func isContextValue(operand ast.Expr, info *types.Info) bool {
	call, ok := ast.Unparen(operand).(*ast.CallExpr)
	if !ok {
		return false
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Value" {
		return false
	}

	recv, ok := info.Types[sel.X]
	if !ok {
		return false
	}

	named, ok := types.Unalias(recv.Type).(*types.Named)

	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == "context" && named.Obj().Name() == "Context"
}

// embeddedPort looks for a port in the embeddings of an unnamed constraint: interface{ Port }, at any depth.
func (s *scanner) embeddedPort(typ types.Type) string {
	iface, ok := typ.(*types.Interface)
	if !ok {
		return ""
	}

	for embedded := range iface.EmbeddedTypes() {
		if name := s.portName(embedded); name != "" {
			return name
		}

		if name := s.embeddedPort(embedded); name != "" {
			return name
		}
	}

	return ""
}

// position is the physical place of a node: a //line directive does not move it.
func (s *scanner) position(pos token.Pos) token.Position {
	return s.fset.PositionFor(pos, false)
}

// isTypeParam says whether t is a type parameter.
func isTypeParam(t types.Type) bool {
	_, ok := types.Unalias(t).(*types.TypeParam)

	return ok
}

// isEmptyInterface says whether t is `any` or `interface{}` (or a name for one).
func isEmptyInterface(t types.Type) bool {
	if !isInterface(t) {
		return false
	}

	iface, ok := t.Underlying().(*types.Interface)

	return ok && iface.NumMethods() == 0
}

// portName is the name of the interface type t when it is declared in the module, or "".
func (s *scanner) portName(t types.Type) string {
	if t == nil {
		return ""
	}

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

// report judges the sites against the allow-list: the findings are the sites that no entry covers (in the order of
// the files), then the entries whose count is not the number of sites they match.
func (s *scanner) report() []Finding {
	sites := make([]site, 0, len(s.sites))
	for _, st := range s.sites {
		sites = append(sites, st)
	}

	slices.SortFunc(sites, func(a, b site) int {
		return cmp.Or(strings.Compare(a.file, b.file), a.line-b.line, a.col-b.col)
	})

	used := make([]int, len(s.allow))

	var out []Finding

	for _, found := range sites {
		idx := slices.IndexFunc(s.allow, func(entry Allowed) bool {
			return entry.File == found.file && entry.Func == found.function && entry.Type == found.typ
		})
		if idx >= 0 && used[idx] < s.allow[idx].want() {
			used[idx]++

			continue
		}

		msg := found.message

		if idx >= 0 {
			msg = fmt.Sprintf(
				"%s (the allow-list allows %d here, and this is one more. Do not raise the count: add the method to the port)",
				found.message,
				s.allow[idx].want(),
			)
		}

		out = append(out, Finding{
			File: found.file, Line: found.line, Func: found.function, Type: found.typ, Message: msg,
		})
	}

	for i, entry := range s.allow {
		switch {
		case used[i] == 0:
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
		case used[i] < s.allow[i].want():
			out = append(out, Finding{
				Func: entry.Func,
				Type: entry.Type,
				Message: fmt.Sprintf(
					"allow-list entry too high: %s in %s of %s matches %d assertion(s), the entry says %d. Lower the count",
					entry.Type,
					entry.Func,
					entry.File,
					used[i],
					s.allow[i].want(),
				),
			})
		}
	}

	return out
}
