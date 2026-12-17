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
// method of a time, and a method that prints or splits a time that comes from [time.Now] or [time.Unix] with no UTC (or
// In) before it (`time.Now().Format(...)`, `time.Unix(x, 0).Hour()`: the zone of the machine is printed). Times are
// UTC in semaphore: a zone-less input is read as UTC and an output is printed in UTC.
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

			if ok && machineZoneMethod(sel.Sel.Name) && machineZoneReceiver(sel.X, names) {
				count++
			}
		}

		return true
	})

	return count
}

// machineZoneMethod tells if the method prints or splits a time in its own zone: on a time that comes from [time.Now]
// or from the Unix constructors, that zone is the one of the machine.
func machineZoneMethod(name string) bool {
	return slices.Contains([]string{
		"Format", "AppendFormat", "String", "Date", "Clock", "Year", "Month", "Day", "Hour", "Minute", "Weekday",
		"YearDay", "ISOWeek", "Zone", "MarshalJSON", "MarshalText",
	}, name)
}

// machineZoneReceiver tells if the receiver of a method is a time in the zone of the machine: a call of [time.Now],
// [time.Unix], [time.UnixMilli] or [time.UnixMicro], with only zone-keeping
// methods (Add, AddDate, Round, Truncate) after it.
// A UTC or In call in the chain gives the time a zone, so the chain stops being machine-zone there.
func machineZoneReceiver(expr ast.Expr, names map[string]bool) bool {
	for {
		call, ok := expr.(*ast.CallExpr)
		if !ok {
			return false
		}

		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return false
		}

		if isTimePackage(sel.X, names) {
			return slices.Contains([]string{"Now", "Unix", "UnixMilli", "UnixMicro"}, sel.Sel.Name)
		}

		if !slices.Contains([]string{"Add", "AddDate", "Round", "Truncate"}, sel.Sel.Name) {
			return false
		}

		expr = sel.X
	}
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
		{name: "Format of now in UTC", body: `x := time.Now().UTC().Format(time.RFC3339)`, want: 0},
		{name: "a difference", body: `x := time.Now().Sub(start)`, want: 0},
		{name: "the epoch", body: `x := time.Now().Unix()`, want: 0},
		{name: "a variable", body: `x := when.Format(time.RFC3339)`, want: 0},
		{name: "Unix in UTC", body: `x := time.Unix(1, 0).UTC().Hour()`, want: 0},
		{name: "Unix in a zone", body: `x := time.Unix(1, 0).In(zone).Hour()`, want: 0},
		{name: "Format of now", body: `x := time.Now().Format(time.RFC3339)`, want: 1},
		{name: "AppendFormat of now", body: `x := time.Now().AppendFormat(nil, time.RFC3339)`, want: 1},
		{name: "String of now", body: `x := time.Now().String()`, want: 1},
		{name: "Date of now", body: `y, _, _ := time.Now().Date()`, want: 1},
		{name: "Clock of now", body: `h, _, _ := time.Now().Clock()`, want: 1},
		{name: "Year of now", body: `x := time.Now().Year()`, want: 1},
		{name: "Month of now", body: `x := time.Now().Month()`, want: 1},
		{name: "Day of now", body: `x := time.Now().Day()`, want: 1},
		{name: "Hour of now", body: `x := time.Now().Hour()`, want: 1},
		{name: "Minute of now", body: `x := time.Now().Minute()`, want: 1},
		{name: "Weekday of now", body: `x := time.Now().Weekday()`, want: 1},
		{name: "YearDay of now", body: `x := time.Now().YearDay()`, want: 1},
		{name: "ISOWeek of now", body: `y, _ := time.Now().ISOWeek()`, want: 1},
		{name: "Zone of now", body: `n, _ := time.Now().Zone()`, want: 1},
		{name: "MarshalJSON of now", body: `x, _ := time.Now().MarshalJSON()`, want: 1},
		{name: "MarshalText of now", body: `x, _ := time.Now().MarshalText()`, want: 1},
		{name: "Format of Unix", body: `x := time.Unix(1, 0).Format(time.RFC3339)`, want: 1},
		{name: "Hour of UnixMilli", body: `x := time.UnixMilli(1).Hour()`, want: 1},
		{name: "Day of UnixMicro", body: `x := time.UnixMicro(1).Day()`, want: 1},
		{
			name: "Format after Add and Truncate",
			body: `x := time.Now().Add(time.Hour).Truncate(time.Hour).Format("15")`, want: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := "package a\n\nimport \"time\"\n\nfunc f() {\n\t" + tt.body + "\n\t_ = x\n}\n"
			assert.Equal(t, tt.want, localZoneUses(t, fileA, src))
		})
	}

	assert.Equal(t, 1, localZoneUses(t, fileB, "package a\n\nimport t \"time\"\n\nvar x = t.Local\n"))
	assert.Equal(t, 1, localZoneUses(t, fileB, "package a\n\nimport t \"time\"\n\nvar x = t.Now().Format(\"15\")\n"))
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
	called := map[ast.Expr]bool{}

	ast.Inspect(file, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.CallExpr:
			called[node.Fun] = true

			if misusesClock(node, path) {
				count++
			}
		case *ast.BinaryExpr:
			if clockEpochArithmetic(node) {
				count++
			}
		case *ast.SelectorExpr:
			if !called[node] && isTimePackage(node.X, clockPackage()) && node.Sel.Name == "Now" &&
				!clockValueAllowed(path) {
				count++
			}
		}

		return true
	})

	return count
}

// clockPackage is the name that the clock package is imported as.
func clockPackage() map[string]bool { return map[string]bool{"clock": true} }

// clockValueAllowed lists the files that may pass clock.Now as a function value (a constructor or a field that reads
// the date later), each with the reason. A component that is given clock.Now must read dates only: stamps, or a
// comparison with a date of a file, a header or a token. Its windows, pacing, backoff, TTL and deadlines read
// clock.Mono (or clock.Start and clock.Since), and a component that has both takes the one clock of a test for both.
func clockValueAllowed(path string) bool {
	allowed := map[string]string{
		// the schedule tick compares the date of now with the dates of the flag file: a date by nature
		"internal/relay/relaycore/new.go": "schedule ticks",
		// the date of the stamps of the flag data (lastApplied, lastError); no window is computed from it
		"internal/relay/flagdata/consumer.go": "stamps",
		// the date of the stamps of a pass (lastPass, errors); the nudge floor reads elapsed time (Source.elapsed)
		"internal/relay/flagsource/polling/source.go": "stamps",
		// the date of the certificate is compared with its NotBefore and NotAfter; the interval reads elapsed time
		"internal/relay/tlscert/tlscert.go": "certificate dates",
		// the default end of a usage period is a date
		"internal/relay/api/routes.go": "dates of a period",
		// the date of the retention note that the valkey exporter writes
		"exporter/valkeyexporter/exporter.go": "dates of a note",
	}

	for suffix := range allowed {
		if strings.HasSuffix(filepath.ToSlash(path), suffix) {
			return true
		}
	}

	return false
}

// clockEpochArithmetic tells if the expression does arithmetic or a comparison on the epoch reading of a date of the
// clock (`clock.Now().UnixNano() - last`): a window or an interval counted on dates, which a step of the system clock
// changes. A stamp (the value alone, or its argument to Store) is no arithmetic.
func clockEpochArithmetic(expr *ast.BinaryExpr) bool {
	epoch := func(operand ast.Expr) bool {
		call, ok := operand.(*ast.CallExpr)
		if !ok {
			return false
		}

		sel, ok := call.Fun.(*ast.SelectorExpr)

		return ok && isClockCall(sel.X, "Now") && strings.HasPrefix(sel.Sel.Name, "Unix")
	}

	return epoch(expr.X) || epoch(expr.Y)
}

// isClockCall tells if the expression is a call of the named function of the clock package.
func isClockCall(expr ast.Expr, name string) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)

	return ok && isTimePackage(sel.X, clockPackage()) && sel.Sel.Name == name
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
		return isTimePackage(sel.X, clockPackage()) &&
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
		{name: "epoch arithmetic", body: `_ = clock.Now().UnixNano() - last`, want: 1},
		{name: "epoch compared", body: `_ = clock.Now().Unix() < due`, want: 1},
		{name: "epoch as a value", body: `last.Store(clock.Now().UnixNano())`, want: 0},
		{name: "date function as a value", body: `use(clock.Now)`, want: 1},
		{name: "elapsed function as a value", body: `use(clock.Mono)`, want: 0},
		{name: "date call", body: `_ = clock.Now()`, want: 0},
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
// system clock changes: use clock.Start and clock.Since, or clock.Mono for a bound of the process), does arithmetic on
// the epoch reading of clock.Now, passes clock.Now as a function value outside the allow list of clockValueAllowed, or
// pins the clock. It cannot see a date that went through a variable or a field before it was used for a window
// (`now := clock.Now(); ... now.Add(wait)`), nor an injected `now` function that a caller wires to clock.Now in a file
// of the allow list: those are checked by reading, and by the wall-step tests of each component.
// A difference of two dates that is a date by nature (the age of a published stamp) is written from a variable of the
// stamp, not from a call of clock.Now, and says so in a comment.
func TestClockMisuse_Repository(t *testing.T) {
	t.Parallel()

	for file, count := range scanCalls(t, filepath.Join("..", ".."), clockMisuse) {
		assert.Fail(t, file+" uses the clock wrongly "+strconv.Itoa(count)+" times")
	}
}

// stockHandlerUses counts, in one file, the calls of slog.NewTextHandler and slog.NewJSONHandler: the stock handlers
// print the time of a record in the zone of the machine unless ReplaceAttr is slogkit.UTCTime. The command line tools
// build their logger with slogkit.NewTextLogger, which sets it, and the pkgs/slogkit package builds the logger of the
// relay; no other file builds a stock handler.
func stockHandlerUses(t *testing.T, path string, src any) int {
	t.Helper()

	if strings.Contains(filepath.ToSlash(path), "pkgs/slogkit/") {
		return 0
	}

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if ok && isTimePackage(sel.X, map[string]bool{"slog": true}) &&
			(sel.Sel.Name == "NewTextHandler" || sel.Sel.Name == "NewJSONHandler") {
			count++
		}

		return true
	})

	return count
}

func TestStockHandlerUses_Detects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		path string
		body string
		want int
	}{
		{name: "the constructor of slogkit", path: fileA, body: `_ = slogkit.NewTextLogger(w, 0)`, want: 0},
		{name: "text handler", path: fileA, body: `_ = slog.NewTextHandler(w, nil)`, want: 1},
		{name: "json handler", path: fileA, body: `_ = slog.NewJSONHandler(w, nil)`, want: 1},
		{name: "as a value", path: fileA, body: `use(slog.NewTextHandler)`, want: 1},
		{name: "in slogkit", path: "pkgs/slogkit/a.go", body: `_ = slog.NewTextHandler(w, nil)`, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := "package a\n\nfunc f() {\n\t" + tt.body + "\n}\n"
			assert.Equal(t, tt.want, stockHandlerUses(t, tt.path, src))
		})
	}
}

// TestStockHandler_Repository fails when non-test code builds a stock slog handler outside pkgs/slogkit: its time
// attribute would print the zone of the machine. Use slogkit.NewTextLogger.
func TestStockHandler_Repository(t *testing.T) {
	t.Parallel()

	for file, count := range scanCalls(t, filepath.Join("..", ".."), stockHandlerUses) {
		assert.Fail(t, file+" builds a stock slog handler "+strconv.Itoa(count)+" times: use slogkit.NewTextLogger")
	}
}

// guardedImports are the packages whose guards above find a call by the name that the package has in the file (`time`,
// `clock`, `slog`). A file that imports one under another name (renamed, dot or blank) would pass those guards, so
// the product code imports each of them by its own name.
func guardedImports() []string {
	return []string{pkgTime, "log/slog", "github.com/blackbirdworks/semaphore/modules/core/clock"}
}

// aliasedGuardedImports counts the imports of one file that give a guarded package a name of its own.
func aliasedGuardedImports(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution|parser.ImportsOnly)
	require.NoError(t, err)

	count := 0

	for _, spec := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
		require.NoError(t, unquoteErr)

		if spec.Name != nil && slices.Contains(guardedImports(), importPath) {
			count++
		}
	}

	return count
}

func TestAliasedGuardedImports_Detects(t *testing.T) {
	t.Parallel()

	const clockPath = "github.com/blackbirdworks/semaphore/modules/core/clock"

	tests := []struct {
		name        string
		imp         string
		wantAliased int
	}{
		{name: "plain time", imp: `"time"`, wantAliased: 0},
		{name: "time renamed", imp: `t "time"`, wantAliased: 1},
		{name: "time dot", imp: `. "time"`, wantAliased: 1},
		{name: "time blank", imp: `_ "time"`, wantAliased: 1},
		{name: "slog", imp: `"log/slog"`, wantAliased: 0},
		{name: "slog renamed", imp: `logging "log/slog"`, wantAliased: 1},
		{name: "slog dot", imp: `. "log/slog"`, wantAliased: 1},
		{name: "slog blank", imp: `_ "log/slog"`, wantAliased: 1},
		{name: "clock", imp: `"` + clockPath + `"`, wantAliased: 0},
		{name: "clock renamed", imp: `c "` + clockPath + `"`, wantAliased: 1},
		{name: "clock dot", imp: `. "` + clockPath + `"`, wantAliased: 1},
		{name: "clock blank", imp: `_ "` + clockPath + `"`, wantAliased: 1},
		{name: "another package renamed", imp: `str "strings"`, wantAliased: 0},
		{name: "another clock package renamed", imp: `c "example.com/clock"`, wantAliased: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := "package a\n\nimport " + tt.imp + "\n"
			assert.Equal(t, tt.wantAliased, aliasedGuardedImports(t, fileA, src))
		})
	}
}

// TestGuardedImports_Repository fails when non-test code imports time, log/slog or the clock package under another
// name: the guards of this file find their calls by the plain name, so an alias would hide a violation from them.
func TestGuardedImports_Repository(t *testing.T) {
	t.Parallel()

	for file, count := range scanCalls(t, filepath.Join("..", ".."), aliasedGuardedImports) {
		assert.Fail(
			t,
			file+" imports a guarded package under another name "+strconv.Itoa(count)+" times: use its own name",
		)
	}
}
