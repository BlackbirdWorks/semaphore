package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	dirGit       = ".git"
	importJSONv1 = "encoding/json"
	importJSONv2 = "encoding/json/v2"
	jsonkitPath  = "github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// jsonV1Imports returns the files of a Go source tree that import encoding/json (v1), with their paths relative to
// root. Files of every build tag and every test are read: the rule holds for product code and for tests.
func jsonV1Imports(t *testing.T, root string) []string {
	t.Helper()

	var found []string

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if entry.IsDir() {
			if entry.Name() == dirNodeModules || entry.Name() == dirGit {
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(path, ".go") {
			return nil
		}

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		require.NoError(t, parseErr)

		for _, spec := range file.Imports {
			if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == importJSONv1 {
				rel, _ := filepath.Rel(root, path)
				found = append(found, filepath.ToSlash(rel))
			}
		}

		return nil
	})
	require.NoError(t, err)

	slices.Sort(found)

	return found
}

// TestJSON_NoV1Import fails when a file of the repository, test or not, imports encoding/json (v1). The repository
// uses encoding/json/v2 through the option sets of pkgs/jsonkit; there is no allow-list.
func TestJSON_NoV1Import(t *testing.T) {
	t.Parallel()

	assert.Empty(t, jsonV1Imports(t, "../.."), "import encoding/json/v2 with pkgs/jsonkit instead of encoding/json")
}

// jsonV2Params is the number of arguments of a function of encoding/json/v2 that come before its options.
func jsonV2Params() map[string]int {
	return map[string]int{"Marshal": 1, "MarshalWrite": 2, "Unmarshal": 2, "UnmarshalRead": 2}
}

// kitScope is what a file says about pkgs/jsonkit: the name under which it imports the package ("" when it does not).
type kitScope struct {
	name string
}

// isKitCall says whether the expression is a call of a function of the jsonkit package, by the import path.
func (k kitScope) isKitCall(expr ast.Expr) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok || k.name == "" {
		return false
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}

	pkg, ok := sel.X.(*ast.Ident)

	return ok && pkg.Name == k.name
}

// kitScopeOf reads the import of pkgs/jsonkit (under any name but a dot or a blank).
func kitScopeOf(file *ast.File) kitScope {
	scope := kitScope{}

	for _, spec := range file.Imports {
		if importPath, _ := strconv.Unquote(spec.Path.Value); importPath != jsonkitPath {
			continue
		}

		scope.name = filepath.Base(jsonkitPath)

		if spec.Name != nil {
			scope.name = spec.Name.Name
		}

		if scope.name == "." || scope.name == "_" {
			scope.name = ""
		}
	}

	return scope
}

// kitBindings adds to vars the names that the statements of body bind to a call of pkgs/jsonkit by a short variable
// declaration, an assignment or a var declaration. A nested function literal has its own scope: it is not entered.
func kitBindings(body ast.Node, kit kitScope, vars map[string]bool) {
	bind := func(names []ast.Expr, values []ast.Expr) {
		for i, value := range values {
			if i >= len(names) {
				return
			}

			if id, ok := names[i].(*ast.Ident); ok && kit.isKitCall(value) {
				vars[id.Name] = true
			}
		}
	}

	ast.Inspect(body, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.FuncLit:
			return false
		case *ast.AssignStmt:
			bind(typed.Lhs, typed.Rhs)
		case *ast.ValueSpec:
			idents := make([]ast.Expr, 0, len(typed.Names))
			for _, id := range typed.Names {
				idents = append(idents, id)
			}

			bind(idents, typed.Values)
		}

		return true
	})
}

// scopeOfFunc is the names bound to a kit call inside the function: those of the enclosing scope that its parameters
// and results do not shadow, plus its own bindings.
func scopeOfFunc(typ *ast.FuncType, body *ast.BlockStmt, kit kitScope, outer map[string]bool) map[string]bool {
	vars := maps.Clone(outer)

	for _, list := range []*ast.FieldList{typ.Params, typ.Results} {
		if list == nil {
			continue
		}

		for _, field := range list.List {
			for _, id := range field.Names {
				delete(vars, id.Name)
			}
		}
	}

	kitBindings(body, kit, vars)

	return vars
}

// hasKitOption says whether one of the arguments after the first params ones is an option set of pkgs/jsonkit: a call
// of one of its functions (jsonkit.Wire(), the package found by its import path, under whatever name the file gives
// it), or a name that the same function (or the package) bound to such a call. nil, a call of another package, a name
// that comes from anywhere else (a parameter, a field), and an option of encoding/json/v2 or jsontext given by hand are
// not.
func hasKitOption(args []ast.Expr, params int, kit kitScope, vars map[string]bool) bool {
	if len(args) <= params {
		return false
	}

	for _, arg := range args[params:] {
		switch typed := arg.(type) {
		case *ast.CallExpr:
			if kit.isKitCall(typed) {
				return true
			}
		case *ast.Ident:
			if vars[typed.Name] {
				return true
			}
		}
	}

	return false
}

// callsWithoutOptions returns the calls of Marshal, MarshalWrite, Unmarshal and UnmarshalRead of encoding/json/v2 in
// the source that pass no option set of pkgs/jsonkit, as "name at line".
func callsWithoutOptions(t *testing.T, path string, src any) []string {
	t.Helper()

	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	names, found := jsonV2Names(file)
	kit := kitScopeOf(file)

	// the names bound at package level are seen by every function
	global := map[string]bool{}

	for _, decl := range file.Decls {
		if gen, ok := decl.(*ast.GenDecl); ok {
			kitBindings(gen, kit, global)
		}
	}

	check := func(root ast.Node, vars map[string]bool) {
		ast.Inspect(root, func(node ast.Node) bool {
			switch typed := node.(type) {
			case *ast.FuncLit:
				if typed == root {
					return true
				}

				inner := scopeOfFunc(typed.Type, typed.Body, kit, vars)
				found = append(found, callsIn(fset, typed.Body, names, kit, inner)...)

				return false
			case *ast.CallExpr:
				found = append(found, callProblem(fset, typed, names, kit, vars)...)
			}

			return true
		})
	}

	for _, decl := range file.Decls {
		switch typed := decl.(type) {
		case *ast.FuncDecl:
			if typed.Body != nil {
				check(typed.Body, scopeOfFunc(typed.Type, typed.Body, kit, global))
			}
		case *ast.GenDecl:
			check(typed, global)
		}
	}

	return found
}

// jsonV2Names are the names under which the file imports encoding/json/v2, and the problem of a dot import, which the
// guard does not follow.
func jsonV2Names(file *ast.File) (map[string]bool, []string) {
	names := map[string]bool{}

	var problems []string

	for _, spec := range file.Imports {
		importPath, _ := strconv.Unquote(spec.Path.Value)
		if importPath != importJSONv2 {
			continue
		}

		name := "json"
		if spec.Name != nil {
			name = spec.Name.Name
		}

		if name == "." {
			problems = append(problems, "dot import of encoding/json/v2: the guard does not follow it")
		}

		names[name] = true
	}

	return names, problems
}

// callsIn is the calls of the body that pass no option, with the names bound in vars.
func callsIn(
	fset *token.FileSet, body *ast.BlockStmt, names map[string]bool, kit kitScope, vars map[string]bool,
) []string {
	var found []string

	ast.Inspect(body, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.FuncLit:
			inner := scopeOfFunc(typed.Type, typed.Body, kit, vars)
			found = append(found, callsIn(fset, typed.Body, names, kit, inner)...)

			return false
		case *ast.CallExpr:
			found = append(found, callProblem(fset, typed, names, kit, vars)...)
		}

		return true
	})

	return found
}

// callProblem is the problem of one call, as "name at line" (nothing when it passes an option set of pkgs/jsonkit or
// is no call of a function of encoding/json/v2 that takes options).
func callProblem(
	fset *token.FileSet, call *ast.CallExpr, names map[string]bool, kit kitScope, vars map[string]bool,
) []string {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil
	}

	pkg, ok := sel.X.(*ast.Ident)
	if !ok || !names[pkg.Name] {
		return nil
	}

	params, known := jsonV2Params()[sel.Sel.Name]
	if known && !hasKitOption(call.Args, params, kit, vars) {
		return []string{sel.Sel.Name + " at line " + strconv.Itoa(fset.Position(call.Pos()).Line)}
	}

	return nil
}

// TestJSON_OptionsAreGiven fails for a call of encoding/json/v2 that has no option: the defaults of v2 differ from the
// bytes and the leniency that clients rely on, so every call names an option set of pkgs/jsonkit (the stream forms,
// MarshalEncode and UnmarshalDecode, take the options of their encoder or decoder and are not checked).
func TestJSON_OptionsAreGiven(t *testing.T) {
	t.Parallel()

	var problems []string

	err := filepath.WalkDir("../..", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if entry.IsDir() {
			if entry.Name() == dirNodeModules || entry.Name() == dirGit {
				return filepath.SkipDir
			}

			return nil
		}

		slashed := filepath.ToSlash(path)
		// pkgs/jsonkit builds the sets; the test module of the Go provider has the module path of GO Feature Flag, cannot
		// import pkgs/jsonkit, and reads scenario files with options of its own
		if !strings.HasSuffix(path, ".go") || strings.HasPrefix(slashed, "../../pkgs/jsonkit/") ||
			strings.HasPrefix(slashed, "../../openfeature/provider_tests/go-integration-tests/") {
			return nil
		}

		for _, call := range callsWithoutOptions(t, path, nil) {
			problems = append(problems, filepath.ToSlash(path)+": "+call)
		}

		return nil
	})
	require.NoError(t, err)

	// The retentions note is read and written by the public usage family, which may not import pkgs/jsonkit
	// (TestUsagePublic_ImportBoundary): it passes the defaults of v2, as it did before this guard looked at the options.
	// Left for the owner (a decision on how the public family gets its option sets); the count only shrinks.
	before := len(problems)
	problems = slices.DeleteFunc(problems, func(problem string) bool {
		return strings.HasPrefix(problem, "../../"+retentionNote+": ")
	})
	retentionNoteProblems := before - len(problems)

	assert.Empty(t, problems, "pass jsonkit.Wire(), jsonkit.Lenient() or jsonkit.Strict()")
	assert.Equal(t, retentionNoteCalls, retentionNoteProblems,
		"the retentions note passes the defaults of v2 in this many calls: the count only shrinks")
}

const (
	retentionNote      = "internal/usagekit/layout/retention.go"
	retentionNoteCalls = 2
)

func TestCallsWithoutOptions(t *testing.T) {
	t.Parallel()

	const (
		wantMarshalLine4   = "Marshal at line 4"
		wantUnmarshalLine4 = "Unmarshal at line 4"
		wantMarshalLine5   = "Marshal at line 5"
		head               = "package p\nimport jsonv2 \"encoding/json/v2\"\nimport \"" + jsonkitPath + "\"\n"
		pkgY               = "package p\nimport jsonv2 \"encoding/json/v2\"\nimport \"x/jsonkit\"\n"
	)

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{
			name: "with options",
			src: head + "func f() { _, _ = jsonv2.Marshal(1, jsonkit.Wire()); " +
				"_ = jsonv2.Unmarshal(nil, nil, jsonkit.Lenient()) }",
		},
		{
			name: "the kit under another name",
			src: "package p\nimport jsonv2 \"encoding/json/v2\"\nimport kit \"" + jsonkitPath + "\"\n" +
				"func f() { _, _ = jsonv2.Marshal(1, kit.Wire()) }",
		},
		{
			name: "a variable built from the sets",
			src:  head + "func f() { opts := jsonkit.Wire(); _, _ = jsonv2.Marshal(1, opts) }",
		},
		{
			name: "a name bound in another function is no binding here",
			src: head + "func g() { opts := jsonkit.Wire(); _, _ = jsonv2.Marshal(1, opts) }\n" +
				"func f(opts jsonv2.Options) { _, _ = jsonv2.Marshal(1, opts) }",
			want: []string{"Marshal at line 5"},
		},
		{
			name: "a parameter shadows a package variable",
			src:  head + "var opts = jsonkit.Wire()\nfunc f(opts jsonv2.Options) { _, _ = jsonv2.Marshal(1, opts) }",
			want: []string{wantMarshalLine5},
		},
		{
			name: "a function literal with a parameter of a bound name",
			src: head + "func f() { opts := jsonkit.Wire(); _, _ = jsonv2.Marshal(1, opts); " +
				"_ = func(opts jsonv2.Options) { _, _ = jsonv2.Marshal(1, opts) } }",
			want: []string{wantMarshalLine4},
		},
		{
			name: "a function literal sees the name of its function",
			src:  head + "func f() { opts := jsonkit.Wire(); _ = func() { _, _ = jsonv2.Marshal(1, opts) } }",
		},
		{
			name: "a dot import",
			src:  "package p\nimport . \"encoding/json/v2\"\nfunc f() { _, _ = Marshal(1) }",
			want: []string{"dot import of encoding/json/v2: the guard does not follow it"},
		},
		{
			name: "a package variable built from the sets",
			src:  head + "var opts = jsonkit.Wire()\nfunc f() { _, _ = jsonv2.Marshal(1, opts) }",
		},
		{
			name: "a name that is no kit call: default options",
			src:  head + "func f() { opts := jsonv2.DefaultOptionsV2(); _, _ = jsonv2.Marshal(1, opts) }",
			want: []string{wantMarshalLine4},
		},
		{
			name: "a parameter",
			src:  head + "func f(opts jsonv2.Options) { _, _ = jsonv2.Marshal(1, opts) }",
			want: []string{wantMarshalLine4},
		},
		{
			name: "a function called jsonkit of another package",
			src:  pkgY + "func f() { _, _ = jsonv2.Marshal(1, jsonkit.Wire()) }",
			want: []string{wantMarshalLine4},
		},
		{
			name: "a variable built from another package",
			src:  pkgY + "func f() { opts := jsonkit.Wire(); _, _ = jsonv2.Marshal(1, opts) }",
			want: []string{wantMarshalLine4},
		},
		{
			name: "nil",
			src:  head + "func f() { _ = jsonv2.Unmarshal(nil, nil, nil) }",
			want: []string{wantUnmarshalLine4},
		},
		{
			name: "an option by hand",
			src:  head + "func f() { _ = jsonv2.Unmarshal(nil, nil, jsonv2.RejectUnknownMembers(true)) }",
			want: []string{wantUnmarshalLine4},
		},
		{
			name: "without options",
			src:  head + "func f() { _, _ = jsonv2.Marshal(1); _ = jsonv2.Unmarshal(nil, nil) }",
			want: []string{wantMarshalLine4, wantUnmarshalLine4},
		},
		{
			name: "stream forms are not checked",
			src:  head + "func f() { _ = jsonv2.MarshalEncode(nil, 1) }",
		},
		{
			name: "another package",
			src:  "package p\nimport \"x/y\"\nfunc f() { _ = y.Marshal(1) }",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, callsWithoutOptions(t, "p.go", tt.src))
		})
	}
}

func TestJSONV1Imports(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	require.NoError(
		t,
		os.WriteFile(filepath.Join(dir, "a.go"), []byte("package a\nimport _ \"encoding/json\"\n"), 0o600),
	)
	require.NoError(
		t,
		os.WriteFile(filepath.Join(dir, "b_test.go"), []byte("package a\nimport _ \"encoding/json/v2\"\n"), 0o600),
	)
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(dir, "c_test.go"),
			[]byte("package a_test\nimport j \"encoding/json\"\nvar _ = j.Valid\n"),
			0o600,
		),
	)

	assert.Equal(t, []string{"a.go", "c_test.go"}, jsonV1Imports(t, dir))
}
