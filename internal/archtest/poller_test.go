package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The schedule of a background loop (interval, jitter, backoff, stop) is pkgs/poller: a loop of the relay does not
// make its own. A time.Ticker or time.Tick in non-test code is such a loop in the making, so the rule below fails for
// one outside pkgs/poller and the allow-list, which names each loop that is not a polling loop, with its reason.

// pollerAllowed is a loop that may keep its own time.Ticker. A Path that ends with a slash is a directory (its loops
// are not converted yet: the entry is not checked for staleness); any other Path is one file, which must still have a
// ticker or the entry is stale.
type pollerAllowed struct {
	Path   string
	Reason string
}

func pollerAllowList() []pollerAllowed {
	return []pollerAllowed{
		{"pkgs/poller/", "the one loop: the ticker source of the callers that keep a seam for it is here"},
		{"modules/core/segment/segmentadmin/", "converted after the segmentadmin split"},
		{
			"exporter/data_exporter.go",
			"the flush timer of the exporter, tied to its event queue and its close: a flush, not a poll",
		},
		{
			"exporter/event_store.go",
			"the periodic clean of the queue of the event store, tied to the store and its close: not a poll",
		},
		{
			"exporter/redshiftexporter/exporter.go",
			"waits for one Redshift statement to finish (fixed rate around a long poll of the remote API, no jitter, no " +
				"backoff): it ends when the statement does, so it is a completion wait, not a schedule",
		},
		{
			"cmd/relayproxy/service/stream/sse.go",
			"the heartbeat of one SSE stream: written to a client at a fixed rate, not a poll",
		},
		{
			"cmd/relayproxy/handler/semaphore/ws_flag_change.go",
			"the ping of one WebSocket client at a fixed rate, not a poll",
		},
	}
}

// tickerSkipped are the directories that are not code of the relay: doubles, tools and the tests' own servers.
func tickerSkipped() []string {
	return []string{
		"testhelpers", "modules/core/testhelpers", "internal/loadtest", "internal/fleet", "internal/testproxy",
		"internal/archtest", "internal/docstest", "openfeature", "cmd/relayproxy/testdata", "docs", "node_modules",
		"cmd/relayproxy/flagsource/objectstore/storetest", "modules/core/segment/segmenttest",
		"modules/core/segment/segmentadmin/admintest",
	}
}

// tickersIn counts the calls of time.NewTicker and time.Tick in the source of a file.
func tickersIn(t *testing.T, path string) int {
	t.Helper()

	src, err := os.ReadFile(path)
	require.NoError(t, err)

	return tickersInSource(t, path, src)
}

func tickersInSource(t *testing.T, name string, src []byte) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	require.NoError(t, err)

	timeName := ""

	for _, spec := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
		require.NoError(t, unquoteErr)

		if importPath != "time" {
			continue
		}

		timeName = "time"
		if spec.Name != nil {
			timeName = spec.Name.Name
		}
	}

	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		pkg, ok := sel.X.(*ast.Ident)
		if ok && timeName != "" && pkg.Name == timeName && (sel.Sel.Name == "NewTicker" || sel.Sel.Name == "Tick") {
			count++
		}

		return true
	})

	return count
}

// scanTickers lists the non-test files of the tree that call time.NewTicker or time.Tick, by relative path.
func scanTickers(t *testing.T, root string) map[string]int {
	t.Helper()

	skipped := tickerSkipped()
	found := map[string]int{}

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) || entry.Name() == "vendor" {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			if count := tickersIn(t, path); count > 0 {
				found[rel] = count
			}
		}

		return nil
	})
	require.NoError(t, err)

	return found
}

// tickerProblems compares what the scan found with the allow-list.
func tickerProblems(found map[string]int, list []pollerAllowed) []string {
	var problems []string

	for rel := range found {
		if !slices.ContainsFunc(list, func(entry pollerAllowed) bool { return pollerCovers(entry, rel) }) {
			problems = append(problems, rel+": time.NewTicker or time.Tick outside pkgs/poller: run the loop with "+
				"poller.Run, or add the file to the allow-list with the reason it is not a polling loop")
		}
	}

	for _, entry := range list {
		if !strings.HasSuffix(entry.Path, "/") && found[entry.Path] == 0 {
			problems = append(problems, entry.Path+": the entry is stale, the file has no ticker: remove it")
		}
	}

	slices.Sort(problems)

	return problems
}

func pollerCovers(entry pollerAllowed, rel string) bool {
	if strings.HasSuffix(entry.Path, "/") {
		return strings.HasPrefix(rel, entry.Path)
	}

	return rel == entry.Path
}

// TestPoller_NoOtherLoops fails when non-test code makes its own time.Ticker outside pkgs/poller and the allow-list.
func TestPoller_NoOtherLoops(t *testing.T) {
	t.Parallel()

	list := pollerAllowList()

	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.Path)
	}

	for _, problem := range tickerProblems(scanTickers(t, "../.."), list) {
		assert.Fail(t, problem)
	}
}

func TestPoller_Checker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		src   string
		count int
	}{
		{"a ticker", "package p\nimport \"time\"\nfunc f() { _ = time.NewTicker(time.Second) }\n", 1},
		{"a tick and an alias", "package p\nimport t \"time\"\nfunc f() { _ = t.Tick(1); _ = t.NewTicker(1) }\n", 2},
		{"a timer is not a ticker", "package p\nimport \"time\"\nfunc f() { _ = time.NewTimer(1); _ = time.After(1) }\n", 0},
		{"no time import", "package p\nfunc f() { var time struct{ Tick func() }; time.Tick() }\n", 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.count, tickersInSource(t, "x.go", []byte(tt.src)))
		})
	}

	list := []pollerAllowed{{"a/", "r"}, {"b.go", "r"}, {"c.go", "r"}}
	problems := tickerProblems(map[string]int{"a/x.go": 1, "b.go": 1, "d.go": 2}, list)

	assert.Len(t, problems, 2)
	assert.Contains(t, problems[0], "c.go: the entry is stale")
	assert.Contains(t, problems[1], "d.go: time.NewTicker")
}
