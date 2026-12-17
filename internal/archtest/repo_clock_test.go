package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	importTime = "time"
	clockDir   = "modules/core/clock"

	reasonMeasurement = "measurement: a duration for a log, metric or span stays on the real clock"
	reasonContext     = "bound to a context deadline: the runtime enforces it on the real clock"
	reasonNetwork     = "network deadline: the runtime poller enforces it on the real clock"
	reasonLoadTool    = "load tool: measures the real elapsed time of the run"
	reasonTestKit     = "test support code: measures real elapsed time of a live store"
	reasonOpenPR      = "open pull request, convert after"
)

// clockAllowed is every product file that may read the wall clock directly, with the number of calls of time.Now,
// time.Since and time.Until it holds. Everything else reads clock.Now, clock.Mono or clock.Start.
var clockAllowed = map[string]struct {
	calls  int
	reason string
}{
	"pkgs/connectcheck/run.go":                                      {2, reasonMeasurement},
	"testhelpers/untrustedtls/untrustedtls.go":                      {2, "test certificate: its validity must match the real clock the TLS library checks"},
	"cmd/relayproxy/relayapp/relay.go":                              {1, reasonContext},
	"internal/loadtest/soak.go":                                     {6, reasonLoadTool},
	"internal/loadtest/paced.go":                                    {6, reasonLoadTool},
	"internal/loadtest/relay/relay.go":                              {2, reasonLoadTool},
	"internal/relay/flagsource/polling/bound.go":                    {1, reasonContext},
	"internal/relay/flagsource/polling/lane.go":                     {1, reasonContext},
	"internal/relay/flagdata/consumer.go":                           {1, reasonContext},
	"internal/relay/relaycore/new.go":                               {1, reasonContext},
	"internal/relay/segmentstore/connections.go":                    {1, reasonContext},
	"internal/relay/flagsource/objectstore/valkeystore/classify.go": {1, reasonContext},
	"internal/relay/flagsource/objectstore/redisstore/classify.go":  {1, reasonContext},
	"sdk/v1/usage/internal/kvstore/reduce.go":                       {1, reasonContext},
	"modules/core/segment/valkeysegment/result.go":                  {1, reasonContext},
	"modules/core/segment/budget.go":                                {1, reasonContext},
	"internal/relay/handler/semaphore/ws_flag_change.go":            {4, reasonNetwork},
	"exporter/manager.go":                                           {2, reasonOpenPR},
	"modules/core/segment/segmenttest/sentinel.go":                  {5, reasonTestKit},
	"modules/core/segment/segmenttest/locksuite.go":                 {2, reasonTestKit},
}

// wallClockCalls counts, per file of root (without tests and without the clock package), the calls of time.Now,
// time.Since and time.Until. A file that imports time under another name, or with a dot, is reported by name: the
// guard does not resolve an alias.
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

		for _, spec := range file.Imports {
			if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == importTime &&
				spec.Name != nil && spec.Name.Name != importTime {
				aliased = append(aliased, rel)
			}
		}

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
			if ok && pkg.Name == importTime && pkg.Obj == nil &&
				(sel.Sel.Name == "Now" || sel.Sel.Name == "Since" || sel.Sel.Name == "Until") {
				calls[rel]++
			}

			return true
		})

		return nil
	})
	require.NoError(t, err)

	return calls, aliased
}

// TestClock_NoDirectWallClock fails when a product file outside modules/core/clock calls time.Now, time.Since or
// time.Until, except the files of the allow-list (each with its reason and its number of calls), so that a new
// direct call is a failure and tests can drive the clock.
func TestClock_NoDirectWallClock(t *testing.T) {
	t.Parallel()

	calls, aliased := wallClockCalls(t, "../..")

	assert.Empty(t, aliased, "import time under its own name: the guard does not follow an alias")

	want := map[string]int{}
	for file, entry := range clockAllowed {
		assert.NotEmpty(t, entry.reason, file)

		want[file] = entry.calls
	}

	assert.Equal(t, want, calls,
		"read the clock with clock.Now, clock.Mono or clock.Start (modules/core/clock); a measurement for a log or a "+
			"metric may be listed in clockAllowed with its reason")
}
