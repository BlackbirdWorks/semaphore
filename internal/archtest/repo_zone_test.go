package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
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

// clockMisuse counts, in one file, the uses of the clock package that its two readings forbid: a duration computed from
// dates (`clock.Now().Sub(x)`, `x.Sub(clock.Now())`, `time.Since(clock.Now())`: a step of the system clock changes
// it; use clock.Start and clock.Since) and a call of clock.Pin outside the clocktest package.
func clockMisuse(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && misusesClock(call, path) {
			count++
		}

		return true
	})

	return count
}

// isClockCall tells if the expression is a call of the named function of the clock package.
func isClockCall(expr ast.Expr, name string) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)

	return ok && isTimePackage(sel.X, map[string]bool{"clock": true}) && sel.Sel.Name == name
}

// misusesClock tells if the call computes a duration from a date of the clock, or pins the clock outside clocktest.
func misusesClock(call *ast.CallExpr, path string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}

	isNow := func(expr ast.Expr) bool { return isClockCall(expr, "Now") }

	switch sel.Sel.Name {
	case "Sub":
		return isNow(sel.X) || slices.ContainsFunc(call.Args, isNow)
	case "Since":
		return slices.ContainsFunc(call.Args, isNow)
	case "Pin":
		return isTimePackage(sel.X, map[string]bool{"clock": true}) &&
			!strings.Contains(filepath.ToSlash(path), "testhelpers/clocktest/")
	}

	return false
}

func TestClockMisuse_Detects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want int
	}{
		{name: "a stamp", body: `_ = clock.Now().Unix()`, want: 0},
		{name: "elapsed", body: `_ = clock.Since(start)`, want: 0},
		{name: "date minus date", body: `_ = clock.Now().Sub(start)`, want: 1},
		{name: "date as argument", body: `_ = start.Sub(clock.Now())`, want: 1},
		{name: "time.Since of a date", body: `_ = time.Since(clock.Now())`, want: 1},
		{name: "pin", body: `clock.Pin(nil, nil)`, want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := "package a\n\nfunc f() {\n\t" + tt.body + "\n}\n"
			assert.Equal(t, tt.want, clockMisuse(t, fileA, src))
		})
	}
}

// TestClockMisuse_Repository fails when non-test code computes a duration from clock.Now (a date, which a step of the
// system clock changes: use clock.Start and clock.Since, or clock.Mono for a bound of the process) or pins the clock.
// A difference of two dates that is a date by nature (the age of a published stamp) is written from a variable of the
// stamp, not from a call of clock.Now, and says so in a comment.
func TestClockMisuse_Repository(t *testing.T) {
	t.Parallel()

	for file, count := range scanCalls(t, filepath.Join("..", ".."), clockMisuse) {
		assert.Fail(t, file+" uses the clock wrongly "+strconv.Itoa(count)+" times")
	}
}
