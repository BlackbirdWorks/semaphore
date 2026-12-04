package archtest_test

import (
	"fmt"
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
// make its own. A [time.Ticker] or [time.Tick] in non-test code, and a wait on a timer in a for loop (time.After,
// time.NewTimer, Timer.Reset, time.Sleep), is such a loop in the making, so the rule below fails for one outside
// pkgs/poller, pkgs/ctxwait and the allow-list, which names each loop that is not a polling loop, with its reason.

// pollerAllowed is a loop that may keep its own schedule. A Path that ends with a slash is a directory and any other
// Path is one file: either must still have a site of the rule, or the entry is stale.
type pollerAllowed struct {
	Path   string
	Reason string
}

func pollerAllowList() []pollerAllowed {
	return []pollerAllowed{
		{"pkgs/poller/", "the one loop: the ticker source of the callers that keep a seam for it is here"},
		{
			"exporter/data_exporter.go",
			"the flush timer of the exporter, tied to its event queue and its close: a flush, not a poll",
		},
		{
			"exporter/event_store.go",
			"the periodic clean of the queue of the event store, tied to the store and its close: not a poll",
		},
		{
			"exporter/manager.go",
			"reportDrops: one timer after each drop log line so that the log is written at most once every dropLogInterval, " +
				"then back to the drop signal: a rate limit on a log, not a poll",
		},
		{
			"variation.go",
			"the drop log of the evaluation events: one timer after each log line so that it is written at most once every " +
				"dropLogInterval, then back to the drop signal: a rate limit on a log, not a poll",
		},
		{
			"internal/relay/service/stream/sse.go",
			"the heartbeat of one SSE stream: written to a client at a fixed rate, not a poll",
		},
		{
			"internal/relay/handler/semaphore/ws_flag_change.go",
			"the ping of one WebSocket client at a fixed rate, not a poll",
		},
	}
}

// Shapes of a schedule that the rule finds in non-test code. The first is a call anywhere; the others only count in the
// body of a for loop, where a wait on a timer is a poll or a retry in the making.
const (
	shapeTicker = "ticker"
	shapeAfter  = "time.After in a loop"
	shapeTimer  = "time.NewTimer in a loop"
	shapeSleep  = "time.Sleep in a loop"
	shapeReset  = "Timer.Reset in a loop"
)

// loopWaitExempt are the directories whose timers are the wait of the module: the loop shapes (not the ticker) are
// not checked there.
func loopWaitExempt() []string {
	return []string{"pkgs/poller/", "pkgs/ctxwait/"}
}

// schedulesIn lists the shapes found in the source of a file.
func schedulesIn(t *testing.T, path string) []string {
	t.Helper()

	src, err := os.ReadFile(path)
	require.NoError(t, err)

	return schedulesInSource(t, path, src)
}

// timeImport returns the name that the file gives the time package ("" for none), and whether it is a dot import.
func timeImport(t *testing.T, file *ast.File) (string, bool) {
	t.Helper()

	name := ""
	dot := false

	for _, spec := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
		require.NoError(t, unquoteErr)

		if importPath != "time" {
			continue
		}

		name = "time"
		if spec.Name != nil {
			name = spec.Name.Name
		}

		dot = name == "."
	}

	return name, dot
}

// isTimerMaker tells whether a function of the time package returns a timer.
func isTimerMaker(name string) bool {
	return name == "NewTimer" || name == "AfterFunc"
}

// timeUse is how a file refers to the time package: by Local name, or with a dot import.
type timeUse struct {
	Local string
	Dot   bool
}

// funcOf is the name of the function of the time package that call calls, or "".
func (use timeUse) funcOf(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		pkg, ok := fun.X.(*ast.Ident)
		// an identifier that the parser resolved to a declaration of the file is a local that shadows the package
		if ok && !use.Dot && pkg.Name == use.Local && pkg.Obj == nil {
			return fun.Sel.Name
		}
	case *ast.Ident:
		if use.Dot {
			return fun.Name
		}
	}

	return ""
}

// isTimerType tells whether expr is the type [time.Timer] or a pointer to it.
func (use timeUse) isTimerType(expr ast.Expr) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}

	if ident, ok := expr.(*ast.Ident); ok {
		return use.Dot && ident.Name == "Timer"
	}

	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Timer" {
		return false
	}

	pkg, ok := sel.X.(*ast.Ident)

	return ok && pkg.Name == use.Local && pkg.Obj == nil
}

// exprName is the name that a variable or a field goes by: x for x and for a.x.
func exprName(expr ast.Expr) string {
	switch typed := expr.(type) {
	case *ast.Ident:
		return typed.Name
	case *ast.SelectorExpr:
		return typed.Sel.Name
	case *ast.StarExpr:
		return exprName(typed.X)
	}

	return ""
}

// timerNames are the names of the variables and fields that hold a [time.Timer]: assigned from [time.NewTimer] or
// [time.AfterFunc], or declared with the type.
func (use timeUse) timerNames(file *ast.File) map[string]bool {
	names := map[string]bool{}

	ast.Inspect(file, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.AssignStmt:
			use.assigned(typed, names)
		case *ast.Field:
			use.declared(typed.Type, typed.Names, names)
		case *ast.ValueSpec:
			use.declared(typed.Type, typed.Names, names)
			use.initialized(typed, names)
		}

		return true
	})

	return names
}

func (use timeUse) assigned(assign *ast.AssignStmt, names map[string]bool) {
	for i, rhs := range assign.Rhs {
		call, ok := rhs.(*ast.CallExpr)
		if !ok || i >= len(assign.Lhs) {
			continue
		}

		if name := use.funcOf(call); isTimerMaker(name) {
			names[exprName(assign.Lhs[i])] = true
		}
	}
}

// initialized records the names of a var declaration that starts from [time.NewTimer] or [time.AfterFunc].
func (use timeUse) initialized(spec *ast.ValueSpec, names map[string]bool) {
	for i, value := range spec.Values {
		call, ok := value.(*ast.CallExpr)
		if !ok || i >= len(spec.Names) {
			continue
		}

		if name := use.funcOf(call); isTimerMaker(name) {
			names[spec.Names[i].Name] = true
		}
	}
}

func (use timeUse) declared(typ ast.Expr, idents []*ast.Ident, names map[string]bool) {
	if typ == nil || !use.isTimerType(typ) {
		return
	}

	for _, ident := range idents {
		names[ident.Name] = true
	}
}

// classify names the shape of a call, or "": the ticker anywhere, the others only in the body of a loop.
func (use timeUse) classify(call *ast.CallExpr, timers map[string]bool, inLoop bool) string {
	switch name := use.funcOf(call); {
	case name == "NewTicker" || name == "Tick":
		return shapeTicker
	case !inLoop:
		return ""
	case name == "After":
		return shapeAfter
	case name == "NewTimer":
		return shapeTimer
	case name == "Sleep":
		return shapeSleep
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)
	if ok && sel.Sel.Name == "Reset" && timers[exprName(sel.X)] {
		return shapeReset
	}

	return ""
}

// collect records, by position, the shape of every schedule call under root. Inside a loop, a function literal that
// the loop declares is not run by it: a loop inside it is found on its own.
func (use timeUse) collect(root ast.Node, inLoop bool, timers map[string]bool, sites map[int]string) {
	ast.Inspect(root, func(node ast.Node) bool {
		if _, lit := node.(*ast.FuncLit); lit && inLoop && node != root {
			return false
		}

		if call, ok := node.(*ast.CallExpr); ok {
			if shape := use.classify(call, timers, inLoop); shape != "" {
				sites[int(call.Pos())] = shape
			}
		}

		return true
	})
}

// schedulesInSource lists the shapes of a schedule in the source of a file, one entry for each site.
func schedulesInSource(t *testing.T, name string, src []byte) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	require.NoError(t, err)

	local, dot := timeImport(t, file)
	if local == "" {
		return nil
	}

	use := timeUse{Local: local, Dot: dot}
	timers := use.timerNames(file)
	sites := map[int]string{} // by position: a nested loop sees a call twice

	collect := func(root ast.Node, inLoop bool) { use.collect(root, inLoop, timers, sites) }

	collect(file, false)

	ast.Inspect(file, func(node ast.Node) bool {
		switch loop := node.(type) {
		case *ast.ForStmt:
			collect(loop.Body, true)

			// the condition and the post statement repeat, the initializer does not
			if loop.Cond != nil {
				collect(loop.Cond, true)
			}

			if loop.Post != nil {
				collect(loop.Post, true)
			}
		case *ast.RangeStmt:
			collect(loop.Body, true)
		}

		return true
	})

	var found []string

	for _, shape := range sites {
		found = append(found, shape)
	}

	slices.Sort(found)

	return found
}

// scanSchedules counts the sites of a schedule (see the shapes above) in the non-test files of the tree, by path.
func scanSchedules(t *testing.T, root string) map[string]int {
	t.Helper()

	skipped := clientSkipped()
	found := map[string]int{}

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return fmt.Errorf("rel: %w", relErr)
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			shapes := schedulesIn(t, path)

			if slices.ContainsFunc(loopWaitExempt(), func(dir string) bool { return strings.HasPrefix(rel, dir) }) {
				shapes = slices.DeleteFunc(shapes, func(shape string) bool { return shape != shapeTicker })
			}

			if len(shapes) > 0 {
				found[rel] = len(shapes)
			}
		}

		return nil
	})
	require.NoError(t, err)

	return found
}

// scheduleProblems compares what the scan found with the allow-list.
func scheduleProblems(found map[string]int, list []pollerAllowed) []string {
	var problems []string

	for rel := range found {
		if !slices.ContainsFunc(list, func(entry pollerAllowed) bool { return pollerCovers(entry, rel) }) {
			problems = append(
				problems,
				rel+": a time.NewTicker or time.Tick, or a wait on a timer (time.After, time.NewTimer, "+
					"Timer.Reset, time.Sleep) in a for loop, outside pkgs/poller: run the loop with poller.Run, or add the "+
					"file to the allow-list with the reason it is not a polling loop",
			)
		}
	}

	for _, entry := range list {
		covered := false

		for rel := range found {
			covered = covered || pollerCovers(entry, rel)
		}

		if !covered {
			problems = append(problems, entry.Path+": the entry is stale, nothing under it has a schedule: remove it")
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

// TestPoller_NoOtherLoops fails when non-test code makes its own [time.Ticker] outside pkgs/poller and the allow-list.
func TestPoller_NoOtherLoops(t *testing.T) {
	t.Parallel()

	list := pollerAllowList()

	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.Path)
	}

	for _, problem := range scheduleProblems(scanSchedules(t, "../.."), list) {
		assert.Fail(t, problem)
	}
}

func TestPoller_Checker(t *testing.T) {
	t.Parallel()

	const head = "package p\nimport \"time\"\n"

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{"a ticker", head + "func f() { _ = time.NewTicker(time.Second) }\n", []string{shapeTicker}},
		{
			"a tick and an alias",
			"package p\nimport t \"time\"\nfunc f() { _ = t.Tick(1); _ = t.NewTicker(1) }\n",
			[]string{shapeTicker, shapeTicker},
		},
		{"a timer and an after outside a loop", head + "func f() { _ = time.NewTimer(1); _ = time.After(1) }\n", nil},
		{"a sleep outside a loop", head + "func f() { time.Sleep(1) }\n", nil},
		{"no time import", "package p\nfunc f() { var time struct{ Tick func() }; time.Tick() }\n", nil},
		{
			"after in a for",
			head + "func f(c chan int) { for { select { case <-c: case <-time.After(1): } } }\n",
			[]string{shapeAfter},
		},
		{
			"after in a range",
			head + "func f(c chan int) { for range c { <-time.After(1) } }\n",
			[]string{shapeAfter},
		},
		{"a timer in a for", head + "func f() { for { t := time.NewTimer(1); <-t.C } }\n", []string{shapeTimer}},
		{"a sleep in a for", head + "func f() { for i := 0; i < 3; i++ { time.Sleep(1) } }\n", []string{shapeSleep}},
		{
			"a reset of a timer in a for",
			head + "func f() { t := time.NewTimer(1); for { <-t.C; t.Reset(1) } }\n",
			[]string{shapeReset},
		},
		{
			"a reset of a timer field in a for",
			head + "type s struct{ timer *time.Timer }\nfunc (x *s) f() { for { x.timer.Reset(1) } }\n",
			[]string{shapeReset},
		},
		{
			"a reset of something else in a for",
			head + "type r struct{}\nfunc (r) Reset(int) {}\nfunc f(x r) { for { x.Reset(1) } }\n",
			nil,
		},
		{
			"a nested loop counts a site once",
			head + "func f() { for { for { time.Sleep(1) } } }\n",
			[]string{shapeSleep},
		},
		{
			"a dot import",
			"package p\nimport . \"time\"\nfunc f() { for { Sleep(1); _ = After(1) }; _ = NewTicker(1) }\n",
			[]string{shapeTicker, shapeAfter, shapeSleep},
		},
		{
			"a sleep in the post statement of a for",
			head + "func f() { for ; ok(); time.Sleep(1) { } }\n",
			[]string{shapeSleep},
		},
		{"a sleep in the initializer of a for", head + "func f() { for time.Sleep(1); ok(); { } }\n", nil},
		{
			"a reset of a timer from a var declaration",
			head + "func f() { var t = time.NewTimer(1); for { t.Reset(1) } }\n",
			[]string{shapeReset},
		},
		{
			"a reset of a dot imported timer parameter",
			"package p\nimport . \"time\"\nfunc f(t *Timer) { for { t.Reset(1) } }\n",
			[]string{shapeReset},
		},
		{
			"a renamed import",
			"package p\nimport tm \"time\"\nfunc f() { for { tm.Sleep(1) } }\n",
			[]string{shapeSleep},
		},
		{
			"a local that shadows the time package",
			head + "func f() { time := clock{}; for { time.Sleep(1); _ = time.After(1) } }\n",
			nil,
		},
		{
			"a parameter that shadows the time package",
			head + "func f(time clock) { for { time.Sleep(1) } }\n",
			nil,
		},
		{
			"a sleep in a function literal that a loop declares",
			head + "func f() { for { go func() { time.Sleep(1) }() } }\n",
			nil,
		},
		{
			"a loop in a function literal that a loop declares",
			head + "func f() { for { _ = func() { for { time.Sleep(1) } } } }\n",
			[]string{shapeSleep},
		},
		{
			"a local named like the package, with another import",
			"package p\nimport \"time\"\nfunc f() { for { clock.Sleep(1) } }\n",
			nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, schedulesInSource(t, "x.go", []byte(tt.src)))
		})
	}
}

func TestPoller_Problems(t *testing.T) {
	t.Parallel()

	list := []pollerAllowed{{"a/", "r"}, {"b.go", "r"}, {"c.go", "r"}, {"e/", "r"}}
	problems := scheduleProblems(map[string]int{"a/x.go": 1, "b.go": 1, "d.go": 2}, list)

	require.Len(t, problems, 3)
	assert.Contains(t, problems[0], "c.go: the entry is stale")
	assert.Contains(t, problems[1], "d.go: a time.NewTicker")
	assert.Contains(t, problems[2], "e/: the entry is stale")
}

const pollerImport = "github.com/blackbirdworks/semaphore/pkgs/poller"

// discardedRuns counts the calls of poller.Run in the source whose result is dropped: a call statement, a go or defer
// statement, or an assignment to the blank identifier. A loop that does not run must not be silent: the error is
// returned or logged.
func discardedRuns(t *testing.T, name string, src []byte) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	require.NoError(t, err)

	local := ""

	for _, spec := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
		require.NoError(t, unquoteErr)

		if importPath == pollerImport {
			local = "poller"
			if spec.Name != nil {
				local = spec.Name.Name
			}
		}
	}

	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		for _, dropped := range droppedCalls(node) {
			if isPollerRun(dropped, local) {
				count++
			}
		}

		return true
	})

	return count
}

// droppedCalls are the expressions of a statement whose value is dropped: a call statement, the call of a go or defer
// statement, and the right side of an assignment to the blank identifier.
func droppedCalls(node ast.Node) []ast.Expr {
	switch stmt := node.(type) {
	case *ast.ExprStmt:
		return []ast.Expr{stmt.X}
	case *ast.GoStmt:
		return []ast.Expr{stmt.Call}
	case *ast.DeferStmt:
		return []ast.Expr{stmt.Call}
	case *ast.AssignStmt:
		var dropped []ast.Expr

		for i, rhs := range stmt.Rhs {
			blank, ok := stmt.Lhs[min(i, len(stmt.Lhs)-1)].(*ast.Ident)
			if ok && blank.Name == "_" {
				dropped = append(dropped, rhs)
			}
		}

		return dropped
	}

	return nil
}

// isPollerRun tells whether expr is a call of Run on the poller package imported under local.
func isPollerRun(expr ast.Expr, local string) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}

	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Run" {
		return false
	}

	pkg, ok := sel.X.(*ast.Ident)

	return ok && pkg.Name == local && pkg.Obj == nil
}

// discardAllowed are the files that may drop the result of poller.Run, with the reason: the call cannot fail. It is
// empty: a caller keeps the result, returns it or logs it.
func discardAllowed() map[string]string { return map[string]string{} }

func TestPoller_RunResultIsKept(t *testing.T) {
	t.Parallel()

	const head = "package p\nimport \"" + pollerImport + "\"\nvar tick func(context.Context) error\n"

	tests := []struct {
		name string
		src  string
		want int
	}{
		{"blank assignment", head + "func f() { _ = poller.Run(ctx, cfg, tick) }\n", 1},
		{"call statement", head + "func f() { poller.Run(ctx, cfg, tick) }\n", 1},
		{"defer", head + "func f() { defer poller.Run(ctx, cfg, tick) }\n", 1},
		{"go statement", head + "func f() { go poller.Run(ctx, cfg, tick) }\n", 1},
		{"kept in a variable", head + "func f() { err := poller.Run(ctx, cfg, tick); _ = err }\n", 0},
		{"returned", head + "func f() error { return poller.Run(ctx, cfg, tick) }\n", 0},
		{"checked in an if", head + "func f() { if poller.Run(ctx, cfg, tick) != nil { log() } }\n", 0},
		{
			"renamed import",
			"package p\nimport pl \"" + pollerImport + "\"\nfunc f() { _ = pl.Run(ctx, cfg, tick) }\n",
			1,
		},
		{"another package named poller", "package p\nfunc f() { _ = poller.Run(ctx, cfg, tick) }\n", 0},
		{"another function of the package", head + "func f() { _ = poller.Wait(ctx, 1, nil) }\n", 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, discardedRuns(t, "x.go", []byte(tt.src)))
		})
	}
}

// TestPoller_NoDiscardedRun fails when non-test code drops the result of poller.Run.
func TestPoller_NoDiscardedRun(t *testing.T) {
	t.Parallel()

	root := "../.."
	skipped := clientSkipped()
	allowed := discardAllowed()
	seen := map[string]bool{}

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return fmt.Errorf("rel: %w", relErr)
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			if (strings.HasPrefix(entry.Name(), ".") && rel != ".") || slices.Contains(skipped, rel) {
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}

		src, readErr := os.ReadFile(path)
		require.NoError(t, readErr)

		if discardedRuns(t, rel, src) == 0 {
			return nil
		}

		seen[rel] = true

		if _, ok := allowed[rel]; !ok {
			assert.Fail(t, rel+": the result of poller.Run is dropped: return the error, or log it at error level")
		}

		return nil
	})
	require.NoError(t, err)

	for rel := range allowed {
		assert.True(t, seen[rel], "%s: the entry is stale, the file keeps the result: remove it", rel)
	}
}
