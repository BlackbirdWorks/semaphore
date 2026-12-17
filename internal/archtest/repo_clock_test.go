package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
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
	importTime = "time"
	timeNow    = "Now"
	clockDir   = "modules/core/clock"

	reasonMeasurement = "measurement: a duration for a log, metric or span stays on the real clock"
	reasonContext     = "bound to a context deadline: the runtime enforces it on the real clock"
	reasonNetwork     = "network deadline: the runtime poller enforces it on the real clock"
	reasonLoadTool    = "load tool: measures the real elapsed time of the run"
	reasonTestKit     = "test support code: measures real elapsed time of a live store"
	reasonPublicSDK   = "public SDK package: it may not import the clock of the relay, and takes a clock option"
	reasonOpenPR      = "open pull request, convert after"
	reasonCertificate = "test certificate: its validity must match the real clock the TLS library checks"
)

// clockSite is a product file that may read the wall clock directly: the number of calls it holds, and why.
type clockSite struct {
	reason string
	calls  int
}

// clockAllowed is every product file that may read the wall clock directly. Everything else reads clock.Now,
// clock.Mono or clock.Start.
func clockAllowed() map[string]clockSite {
	return map[string]clockSite{
		"pkgs/connectcheck/run.go":                                      {reasonMeasurement, 2},
		"testhelpers/untrustedtls/untrustedtls.go":                      {reasonCertificate, 2},
		"cmd/relayproxy/relayapp/relay.go":                              {reasonContext, 1},
		"internal/loadtest/soak.go":                                     {reasonLoadTool, 6},
		"internal/loadtest/paced.go":                                    {reasonLoadTool, 6},
		"internal/loadtest/relay/relay.go":                              {reasonLoadTool, 2},
		"internal/relay/flagsource/polling/bound.go":                    {reasonContext, 1},
		"internal/relay/flagsource/polling/lane.go":                     {reasonContext, 1},
		"internal/relay/flagdata/consumer.go":                           {reasonContext, 1},
		"internal/relay/relaycore/new.go":                               {reasonContext, 1},
		"internal/relay/segmentstore/connections.go":                    {reasonContext, 1},
		"internal/relay/flagsource/objectstore/valkeystore/classify.go": {reasonContext, 1},
		"internal/relay/flagsource/objectstore/redisstore/classify.go":  {reasonContext, 1},
		"sdk/v1/usage/client.go":                                        {reasonPublicSDK, 2},
		"sdk/v1/usage/adapters/dynamodbrollup/rollup.go":                {reasonPublicSDK, 1},
		"sdk/v1/usage/adapters/dynamodbstore/store.go":                  {reasonPublicSDK, 1},
		"sdk/v1/usage/adapters/mongostore/store.go":                     {reasonPublicSDK, 1},
		"sdk/v1/usage/adapters/postgresstore/store.go":                  {reasonPublicSDK, 1},
		"sdk/v1/usage/internal/kvstore/reduce.go":                       {reasonContext, 1},
		"modules/core/segment/valkeysegment/result.go":                  {reasonContext, 1},
		"modules/core/segment/budget.go":                                {reasonContext, 1},
		"internal/relay/handler/semaphore/ws_flag_change.go":            {reasonNetwork, 4},
		"exporter/manager.go":                                           {reasonOpenPR, 2},
		"internal/relay/service/stream/options.go":                      {reasonNetwork, 1},
		"internal/testproxy/proxy.go":                                   {reasonTestKit, 1},
		"modules/core/segment/segmenttest/sentinel.go":                  {reasonTestKit, 5},
		"modules/core/segment/segmenttest/locksuite.go":                 {reasonTestKit, 2},
	}
}

// wallClockFuncs are the functions of the time package that read the wall clock.
func wallClockFuncs() []string { return []string{timeNow, "Since", "Until"} }

// timeAliased tells that a file imports time under another name (or with a dot): the guard does not follow it.
func timeAliased(file *ast.File) bool {
	for _, spec := range file.Imports {
		if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == importTime &&
			spec.Name != nil && spec.Name.Name != importTime {
			return true
		}
	}

	return false
}

// wallClockCallsIn counts the references to the wall clock functions of the time package in a file: a call, a method
// value (f := [time.Now]) and a function passed as an argument (Now: [time.Now]) all count.
func wallClockCallsIn(file *ast.File) int {
	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		if pkg, isIdent := sel.X.(*ast.Ident); isIdent && pkg.Name == importTime && pkg.Obj == nil &&
			slices.Contains(wallClockFuncs(), sel.Sel.Name) {
			count++
		}

		return true
	})

	return count
}

// wallClockCalls counts, per file of root (without tests and without the clock package), the calls of the wall clock
// functions of the time package, and lists the files that import time under another name.
func wallClockCalls(t *testing.T, root string) (map[string]int, []string) {
	t.Helper()

	calls := map[string]int{}

	var aliased []string

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			if entry.Name() == dirNodeModules || entry.Name() == dirGit || rel == clockDir {
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		require.NoError(t, parseErr)

		if timeAliased(file) {
			aliased = append(aliased, rel)
		}

		if count := wallClockCallsIn(file); count > 0 {
			calls[rel] = count
		}

		return nil
	})
	require.NoError(t, err)

	return calls, aliased
}

// TestClock_NoDirectWallClock fails when a product file outside modules/core/clock calls [time.Now], [time.Since] or
// [time.Until], except the files of the allow-list (each with its reason and its number of calls), so that a new
// direct call is a failure and tests can drive the clock.
func TestClock_NoDirectWallClock(t *testing.T) {
	t.Parallel()

	calls, aliased := wallClockCalls(t, "../..")

	assert.Empty(t, aliased, "import time under its own name: the guard does not follow an alias")

	want := map[string]int{}

	for file, site := range clockAllowed() {
		assert.NotEmpty(t, site.reason, file)

		want[file] = site.calls
	}

	assert.Equal(t, want, calls,
		"read the clock with clock.Now, clock.Mono or clock.Start (modules/core/clock); a measurement for a log or a "+
			"metric may be listed in clockAllowed with its reason")
}

// The checker counts every reference, and refuses an aliased import.
func TestClock_Checker(t *testing.T) {
	t.Parallel()

	const head = "package p\n\nimport \"time\"\n\n"

	tests := []struct {
		name    string
		src     string
		want    int
		aliased bool
	}{
		{name: "plain call", src: "func f() { _ = time.Now() }", want: 1},
		{name: "since and until", src: "func f(t time.Time) { _ = time.Since(t); _ = time.Until(t) }", want: 2},
		{name: "method value", src: "func f() { g := time.Now; _ = g() }", want: 1},
		{name: "passed as an argument", src: "func h(func() time.Time) {}\nfunc f() { h(time.Now) }", want: 1},
		{name: "field value", src: "type o struct{ Now func() time.Time }\nvar v = o{Now: time.Now}", want: 1},
		{name: "other function", src: "func f() { _ = time.Duration(1); time.Sleep(1) }", want: 0},
		{name: "local variable named time", src: "func f() { time := struct{ Now func() }{}; time.Now() }", want: 0},
		{name: "aliased import", src: "func f() { _ = clk.Now() }", want: 0, aliased: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			src := head + tcase.src
			if tcase.aliased {
				src = "package p\n\nimport clk \"time\"\n\n" + tcase.src
			}

			file, err := parser.ParseFile(token.NewFileSet(), "p.go", src, 0)
			require.NoError(t, err)

			assert.Equal(t, tcase.want, wallClockCallsIn(file))
			assert.Equal(t, tcase.aliased, timeAliased(file))
		})
	}
}
