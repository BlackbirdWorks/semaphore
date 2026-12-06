package archtest_test

import (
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

const (
	awsServicePrefix = "github.com/aws/aws-sdk-go-v2/service/"
	awsBodyPackage   = "github.com/blackbirdworks/semaphore/pkgs/awsbody"
	dirVendor        = "vendor"
)

// awsBodyDerived are the files that build an AWS service client from a configuration that they do not pass through
// pkgs/awsbody themselves, with the file that does it for them.
func awsBodyDerived() map[string]string {
	return map[string]string{
		"internal/connection/tracing.go": "internal/connection/factory.go: every configuration of the factory is built by " +
			"build, which applies awsbody.Config; the clients here are built from a copy of that configuration",
	}
}

// awsBodyUse says what a file does with the AWS SDK: builds service clients, and applies awsbody.Config.
type awsBodyUse struct {
	builds  bool
	applies bool
}

// awsBodyUseOf reads the file for the construction of AWS service clients (the generated NewFromConfig of a
// service package) and for calls of awsbody.Config.
func awsBodyUseOf(t *testing.T, path string) awsBodyUse {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	require.NoError(t, err)

	names := importNames(t, file)

	var use awsBodyUse

	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}

		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		pkg, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}

		importPath := names[pkg.Name]

		switch {
		case importPath == awsBodyPackage && sel.Sel.Name == "Config":
			use.applies = true
		case strings.HasPrefix(importPath, awsServicePrefix) && sel.Sel.Name == "NewFromConfig":
			use.builds = true
		}

		return true
	})

	return use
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

// awsBodyProblems lists the files of the repository that build an AWS service client without the configuration of
// pkgs/awsbody.
func awsBodyProblems(t *testing.T, root string) []string {
	t.Helper()

	derived := awsBodyDerived()
	seen := map[string]bool{}

	var problems []string

	goFiles(t, root, func(path, rel string) {
		use := awsBodyUseOf(t, path)
		_, isDerived := derived[rel]
		seen[rel] = true

		switch {
		case use.builds && !use.applies && !isDerived:
			problems = append(problems, rel+" builds an AWS service client without awsbody.Config: pass the "+
				"configuration through it (the SDK closes the request body when the answer arrives, and net/http then closes "+
				"the connection under the answer), or list the file with the file that does")
		case isDerived && (!use.builds || use.applies):
			problems = append(problems, rel+" is listed as deriving its configuration, and "+
				"no longer needs to be: remove the entry")
		}
	})

	for rel := range derived {
		if !seen[rel] {
			problems = append(problems, rel+" no longer exists: remove the entry")
		}
	}

	slices.Sort(problems)

	return problems
}

// TestAWSBody_Repository fails when non-test code builds an AWS service client from a configuration that did not pass
// through awsbody.Config, which keeps the connections of the clients alive when the answer to a request comes before
// its body is done.
func TestAWSBody_Repository(t *testing.T) {
	t.Parallel()

	for rel, reason := range awsBodyDerived() {
		assert.NotEmpty(t, reason, "%s: an entry has a reason", rel)
	}

	for _, problem := range awsBodyProblems(t, "../..") {
		assert.Fail(t, problem)
	}
}
