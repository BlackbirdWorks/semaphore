package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// localZoneUses counts the places of one file that depend on the time zone of the machine: the [time.Local] variable,
// [time.LoadLocation] and [time.ParseInLocation] (a zone that the code names is a decision to review), and the Local
// method of a time. Times are UTC in semaphore: a zone-less input is read as UTC and an output is printed in UTC.
func localZoneUses(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	names := timeImportNames(t, file)
	zoneNames := []string{"Local", "LoadLocation", "ParseInLocation"}
	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.SelectorExpr:
			if isTimePackage(typed.X, names) && slices.Contains(zoneNames, typed.Sel.Name) {
				count++
			}
		case *ast.CallExpr:
			// the Local method of a time: a call with no argument that is not a package function
			sel, ok := typed.Fun.(*ast.SelectorExpr)
			if ok && len(typed.Args) == 0 && sel.Sel.Name == "Local" && !isTimePackage(sel.X, names) {
				count++
			}
		}

		return true
	})

	return count
}

// timeImportNames are the names that a file gives to the time package.
func timeImportNames(t *testing.T, file *ast.File) map[string]bool {
	t.Helper()

	names := map[string]bool{}

	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		require.NoError(t, err)

		if importPath != pkgTime {
			continue
		}

		name := pkgTime
		if spec.Name != nil {
			name = spec.Name.Name
		}

		names[name] = true
	}

	return names
}

// isTimePackage tells if the expression is the name of the time package.
func isTimePackage(expr ast.Expr, names map[string]bool) bool {
	pkg, ok := expr.(*ast.Ident)

	return ok && names[pkg.Name]
}

// pkgTime is the import path of the time package.
const pkgTime = "time"

func TestLocalZoneUses_Detects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want int
	}{
		{name: "nothing", body: `x := time.Now().UTC()`, want: 0},
		{name: "time.Local", body: `x := time.Unix(0, 0).In(time.Local)`, want: 1},
		{name: "method", body: `x := time.Now().Local()`, want: 1},
		{name: "load", body: `x, _ := time.LoadLocation("Europe/Paris")`, want: 1},
		{name: "parse", body: `x, _ := time.ParseInLocation("2006", "2030", time.UTC)`, want: 1},
		{name: "a method called Local with arguments", body: `x := thing.Local(1)`, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := "package a\n\nimport \"time\"\n\nfunc f() {\n\t" + tt.body + "\n\t_ = x\n}\n"
			assert.Equal(t, tt.want, localZoneUses(t, fileA, src))
		})
	}

	assert.Equal(t, 1, localZoneUses(t, fileB, "package a\n\nimport t \"time\"\n\nvar x = t.Local\n"))
}

// TestLocalZone_Repository fails when non-test code depends on the time zone of the machine: every time that the
// product reads, stores, compares or prints is UTC (a time with no zone in a file is UTC), so that a server gives the
// same answer in every zone. A zone that is named on purpose needs a new rule here, with its reason.
func TestLocalZone_Repository(t *testing.T) {
	t.Parallel()

	for file, count := range scanCalls(t, filepath.Join("..", ".."), localZoneUses) {
		assert.Fail(t, file+" uses the local time zone "+strconv.Itoa(count)+" times: use UTC")
	}
}
