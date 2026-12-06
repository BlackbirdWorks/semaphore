package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	awsServicePrefix = "github.com/aws/aws-sdk-go-v2/service/"
	awsBodyPackage   = "github.com/blackbirdworks/semaphore/pkgs/awsbody"
	dirVendor        = "vendor"
)

// awsBodyProducers are the places that pass a configuration to NewFromConfig without applying awsbody.Config in the
// same function: each is "file|function|argument as written" and has the reason that the configuration it passes is
// one that went through awsbody.Config. Nothing else is accepted: the list is short on purpose, and an entry that no
// call matches any more is reported.
func awsBodyProducers() map[string]string {
	const build = "internal/connection/factory.go: build applies awsbody.Config to the base of every configuration " +
		"of the factory"

	return map[string]string{
		"internal/connection/tracing.go|SQS|cfg": "cfg comes from AWSConfig, the configuration that " +
			build,
		"internal/connection/tracing.go|DynamoDB|*cfg": "cfg is the configuration that withEntry passes, which " +
			build,
		"internal/connection/factory.go|S3|*cfg": "cfg is the configuration that withEntry passes, which " +
			build,
		"internal/connection/factory.go|assumeRole|*cfg": "cfg is the configuration that build passes: " + build,
		"internal/connection/factory.go|assumeRole|anonymous": "anonymous is a copy of the configuration that " +
			"build passes: " + build,
	}
}

// awsBodyScan is what the guard found in one file.
type awsBodyScan struct {
	fset     *token.FileSet
	used     map[string]bool // the producers that a call matched
	rel      string
	problems []string
}

// isConfigCall tells whether the expression is a call of awsbody.Config.
func isConfigCall(expr ast.Expr, names map[string]string) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}

	pkg, ok := sel.X.(*ast.Ident)

	return ok && names[pkg.Name] == awsBodyPackage && sel.Sel.Name == "Config"
}

// isNewFromConfig tells whether the expression is a call of NewFromConfig of an AWS service package.
func isNewFromConfig(call *ast.CallExpr, names map[string]string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}

	pkg, ok := sel.X.(*ast.Ident)

	return ok && strings.HasPrefix(names[pkg.Name], awsServicePrefix) && sel.Sel.Name == "NewFromConfig"
}

// unwrap removes the parentheses, stars and address-of operators around an expression.
func unwrap(expr ast.Expr) ast.Expr {
	for {
		switch inner := expr.(type) {
		case *ast.ParenExpr:
			expr = inner.X
		case *ast.StarExpr:
			expr = inner.X
		case *ast.UnaryExpr:
			if inner.Op != token.AND {
				return expr
			}

			expr = inner.X
		default:
			return expr
		}
	}
}

// assignments is what a declaration does with awsbody.Config: which identifiers get its result, and where it is
// dropped.
type assignments struct {
	names     map[string]string
	fset      *token.FileSet
	allConfig map[string]bool // an identifier that every assignment gives the result of awsbody.Config
	assigned  map[string]bool
	dropped   []int
}

// note records one assignment of rhs to lhs.
func (a *assignments) note(lhs, rhs ast.Expr) {
	isCfg := isConfigCall(rhs, a.names)

	ident, ok := lhs.(*ast.Ident)
	if !ok {
		return
	}

	switch {
	case ident.Name == "_":
		if isCfg {
			a.dropped = append(a.dropped, a.fset.Position(rhs.Pos()).Line)
		}
	case a.assigned[ident.Name]:
		a.allConfig[ident.Name] = a.allConfig[ident.Name] && isCfg
	default:
		a.assigned[ident.Name], a.allConfig[ident.Name] = true, isCfg
	}
}

// visit reads one node of the declaration.
func (a *assignments) visit(node ast.Node) bool {
	switch stmt := node.(type) {
	case *ast.ExprStmt:
		if isConfigCall(stmt.X, a.names) {
			a.dropped = append(a.dropped, a.fset.Position(stmt.Pos()).Line)
		}
	case *ast.AssignStmt:
		for i, lhs := range stmt.Lhs {
			if len(stmt.Rhs) == len(stmt.Lhs) {
				a.note(lhs, stmt.Rhs[i])
			} else {
				a.note(lhs, stmt.Rhs[0])
			}
		}
	case *ast.ValueSpec:
		for i, name := range stmt.Names {
			if i < len(stmt.Values) {
				a.note(name, stmt.Values[i])
			}
		}
	}

	return true
}

// assignmentsIn reads the assignments of one declaration. An identifier that is also assigned something else is not
// one that holds the result of awsbody.Config.
func assignmentsIn(decl ast.Decl, names map[string]string, fset *token.FileSet) *assignments {
	found := &assignments{
		names: names, fset: fset, allConfig: map[string]bool{}, assigned: map[string]bool{},
	}

	ast.Inspect(decl, found.visit)

	return found
}

// aliasProblems lists the imports of pkgs/awsbody and of AWS service packages that have a name of their own.
func aliasProblems(t *testing.T, file *ast.File, rel string, fset *token.FileSet) []string {
	t.Helper()

	var problems []string

	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		require.NoError(t, err)

		if spec.Name != nil && (importPath == awsBodyPackage || strings.HasPrefix(importPath, awsServicePrefix)) {
			problems = append(problems, fmt.Sprintf("%s:%d imports %s under the name %q: import it under "+
				"its own name, the guard of awsbody.Config does not resolve aliases",
				rel, fset.Position(spec.Pos()).Line, importPath, spec.Name.Name))
		}
	}

	return problems
}

// awsBodyScanFile reads one file for the construction of AWS service clients: the argument of each NewFromConfig is
// a call of awsbody.Config, or an identifier that the function got from one, or a producer of the list. An aliased
// import of pkgs/awsbody or of an AWS service package, and a dropped result of awsbody.Config, are reported.
func awsBodyScanFile(t *testing.T, path, rel string, src any, producers map[string]string) awsBodyScan {
	t.Helper()

	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	names := importNames(t, file)
	scan := awsBodyScan{fset: fset, rel: rel, used: map[string]bool{}, problems: aliasProblems(t, file, rel, fset)}

	for _, decl := range file.Decls {
		funcName := ""
		if declared, ok := decl.(*ast.FuncDecl); ok {
			funcName = declared.Name.Name
		}

		found := assignmentsIn(decl, names, fset)

		for _, line := range found.dropped {
			scan.problems = append(scan.problems, fmt.Sprintf("%s:%d drops the result of awsbody.Config: "+
				"pass it to NewFromConfig, the argument is not modified", rel, line))
		}

		ast.Inspect(decl, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if ok && isNewFromConfig(call, names) && len(call.Args) > 0 {
				scan.checkCall(call, funcName, found, producers)
			}

			return true
		})
	}

	return scan
}

// checkCall checks the configuration that one NewFromConfig call of the function gets.
func (scan *awsBodyScan) checkCall(
	call *ast.CallExpr, funcName string, found *assignments, producers map[string]string,
) {
	arg := unwrap(call.Args[0])
	text := types.ExprString(call.Args[0])
	key := scan.rel + "|" + funcName + "|" + text
	ident, isIdent := arg.(*ast.Ident)

	switch {
	case isConfigCall(arg, found.names), isIdent && found.allConfig[ident.Name]:
	case producers[key] != "":
		scan.used[key] = true
	default:
		scan.problems = append(scan.problems, fmt.Sprintf("%s:%d builds an AWS service client from %q, which did not "+
			"go through awsbody.Config in this function: pass the configuration through it (the SDK closes the request "+
			"body when the answer arrives, and net/http then closes the connection under the answer), or list the "+
			"call in awsBodyProducers with the reason", scan.rel, scan.fset.Position(call.Pos()).Line, text))
	}
}

// goFiles calls visit with the path and the slash path of each non-test Go file of the repository that is code of the
// relay.
func goFiles(t *testing.T, root string, visit func(path, rel string)) {
	t.Helper()

	skipped := clientSkipped()

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		require.NoError(t, relErr)

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) || entry.Name() == dirVendor {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			visit(path, rel)
		}

		return nil
	})
	require.NoError(t, err)
}

// awsBodyProblems lists what is wrong in the non-test code of the repository below root.
func awsBodyProblems(t *testing.T, root string) []string {
	t.Helper()

	producers := awsBodyProducers()
	used := map[string]bool{}

	var problems []string

	goFiles(t, root, func(path, rel string) {
		scan := awsBodyScanFile(t, path, rel, nil, producers)
		problems = append(problems, scan.problems...)

		for key := range scan.used {
			used[key] = true
		}
	})

	for key := range producers {
		if !used[key] {
			problems = append(problems, key+" is listed in awsBodyProducers and no call matches it any more: "+
				"remove the entry")
		}
	}

	slices.Sort(problems)

	return problems
}

// TestAWSBody_Repository fails when non-test code builds an AWS service client from a configuration that did not pass
// through awsbody.Config in the same function (or is listed with a reason), which keeps the connections of the clients
// alive when the answer to a request comes before its body is done.
func TestAWSBody_Repository(t *testing.T) {
	t.Parallel()

	for key, reason := range awsBodyProducers() {
		assert.NotEmpty(t, reason, "%s: an entry has a reason", key)
	}

	for _, problem := range awsBodyProblems(t, "../..") {
		assert.Fail(t, problem)
	}
}

const awsBodyHeader = `package fixture

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
)

var _ = awsbody.StepID

`

// TestAWSBody_Fixtures runs the guard on source text: what it reports and what it accepts.
func TestAWSBody_Fixtures(t *testing.T) {
	t.Parallel()

	const rel = "pkg/fixture.go"

	tests := []struct {
		name      string
		src       string
		producers map[string]string
		header    string // replaces the import block of awsBodyHeader when set
		want      []string
	}{
		{name: "a client without the helper", want: []string{"builds an AWS service client from \"cfg\""}, src: `
func build(cfg aws.Config) *s3.Client { return s3.NewFromConfig(cfg) }`},
		{
			name: "the helper applied to another configuration",
			want: []string{"builds an AWS service client from \"cfg\""},
			src: `
func build(cfg, other aws.Config) *s3.Client {
	hardened := awsbody.Config(&other)
	_ = hardened

	return s3.NewFromConfig(cfg)
}`},
		{name: "an identifier that is also assigned something else", want: []string{"from \"cfg\""}, src: `
func build(other aws.Config) *s3.Client {
	cfg := awsbody.Config(&other)
	cfg = other

	return s3.NewFromConfig(cfg)
}`},
		{name: "the result dropped as a statement", want: []string{"drops the result of awsbody.Config"}, src: `
func build(cfg aws.Config) {
	awsbody.Config(&cfg)
}`},
		{
			name: "the result dropped into the blank identifier",
			want: []string{"drops the result of awsbody.Config"},
			src: `
func build(cfg aws.Config) {
	_ = awsbody.Config(&cfg)
}`,
		},
		{name: "an aliased import of awsbody", want: []string{"pkgs/awsbody under the name \"ab\""},
			header: `package fixture

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	ab "github.com/blackbirdworks/semaphore/pkgs/awsbody"
)
`, src: `
func build(cfg aws.Config) *s3.Client { return s3.NewFromConfig(ab.Config(&cfg)) }`},
		{name: "an aliased import of a service package", want: []string{"under the name \"simple\""},
			header: `package fixture

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	simple "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
)
`, src: `
func build(cfg aws.Config) { _ = simple.NewFromConfig(awsbody.Config(&cfg)) }`},
		{name: "the helper called directly", src: `
func build(cfg aws.Config) *s3.Client { return s3.NewFromConfig(awsbody.Config(&cfg)) }`},
		{name: "the helper assigned, then used", src: `
func build(base aws.Config) *s3.Client {
	cfg := awsbody.Config(&base)

	return s3.NewFromConfig(cfg, func(*s3.Options) {})
}`},
		{name: "the helper assigned, then used in a closure", src: `
func build(base aws.Config) func() *s3.Client {
	cfg := awsbody.Config(&base)

	return func() *s3.Client { return s3.NewFromConfig(cfg) }
}`},
		{name: "a listed producer", producers: map[string]string{rel + "|build|*cfg": "reason"}, src: `
func build(cfg *aws.Config) *s3.Client { return s3.NewFromConfig(*cfg) }`},
		{name: "a listed producer in another function", producers: map[string]string{rel + "|other|*cfg": "reason"},
			want: []string{"builds an AWS service client from \"*cfg\""}, src: `
func build(cfg *aws.Config) *s3.Client { return s3.NewFromConfig(*cfg) }`},
		{name: "no client at all", src: `
func build(cfg aws.Config) aws.Config { return awsbody.Config(&cfg) }`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			header := awsBodyHeader
			if tt.header != "" {
				header = tt.header
			}

			scan := awsBodyScanFile(t, rel, rel, header+tt.src, tt.producers)

			require.Len(t, scan.problems, len(tt.want), "%v", scan.problems)

			for i, want := range tt.want {
				assert.Contains(t, scan.problems[i], want)
			}
		})
	}
}
