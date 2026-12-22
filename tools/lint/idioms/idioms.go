package idioms

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

const rootModulePrefix = "github.com/blackbirdworks/semaphore"

// Analyzers returns all repository idiom analyzers.
func Analyzers() []*analysis.Analyzer {
	return []*analysis.Analyzer{
		LoopWaitAnalyzer(),
		NoSleepAnalyzer(),
		GoRequireAnalyzer(),
		WallClockAnalyzer(),
		ErrTextAnalyzer(),
	}
}

// LoopWaitAnalyzer reports time.After, time.NewTimer, (*time.Timer).Reset, and time.Sleep inside for/range loops
// outside pkgs/poller and pkgs/ctxwait (and outside testing/synctest bubbles for time.Sleep).
func LoopWaitAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "loopwait",
		Doc:  "forbid time.After, time.NewTimer, (*time.Timer).Reset, and non-synctest time.Sleep inside loops",
		Run:  runLoopWait,
	}
}

// NoSleepAnalyzer reports time.Sleep outside pkgs/poller, pkgs/ctxwait, and testing/synctest bubbles.
func NoSleepAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "nosleep",
		Doc:  "forbid time.Sleep outside pkgs/poller, pkgs/ctxwait, and testing/synctest bubbles",
		Run:  runNoSleep,
	}
}

// GoRequireAnalyzer reports goroutines spawned with go that directly or transitively call testify require or
// testing Fatal/Fatalf/FailNow in test files.
func GoRequireAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "gorequire",
		Doc:  "forbid calling testify require or testing fatal methods from a goroutine via helpers",
		Run:  runGoRequire,
	}
}

// WallClockAnalyzer reports time.Now in root-module _test.go files outside testing/synctest bubbles and
// modules/core/clock.
func WallClockAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "wallclock",
		Doc:  "forbid time.Now in non-synctest root-module test files",
		Run:  runWallClock,
	}
}

// ErrTextAnalyzer reports error-text comparisons (err.Error() with ==, !=, strings.Contains/HasPrefix/HasSuffix/
// EqualFold) in non-test files.
func ErrTextAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "errtext",
		Doc:  "forbid inspecting errors by text in non-test code",
		Run:  runErrText,
	}
}

func runLoopWait(pass *analysis.Pass) (any, error) {
	if isExemptTimePkg(pass.Pkg.Path()) {
		return nil, nil
	}

	allows := newAllowTracker(pass, "loopwait")
	st := analyzeSynctest(pass)

	walkWithEnclosing(pass, func(n ast.Node, fn ast.Node, inLoop bool) {
		if !inLoop {
			return
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return
		}
		if name, ok := isTimeFunc(pass, call, "After", "NewTimer", "Sleep"); ok {
			if name == "Sleep" && st.inBubble(fn) {
				return
			}
			if !allows.isAllowed(call.Pos()) {
				pass.Reportf(call.Pos(), "time.%s inside a loop; use pkgs/poller or pkgs/ctxwait", name)
			}
			return
		}
		if isTimerReset(pass, call) {
			if !allows.isAllowed(call.Pos()) {
				pass.Reportf(call.Pos(), "(*time.Timer).Reset inside a loop; use pkgs/poller or pkgs/ctxwait")
			}
		}
	})

	allows.reportUnused(pass)

	return nil, nil
}

func runNoSleep(pass *analysis.Pass) (any, error) {
	if isExemptTimePkg(pass.Pkg.Path()) {
		return nil, nil
	}

	allows := newAllowTracker(pass, "nosleep")
	st := analyzeSynctest(pass)

	walkWithEnclosing(pass, func(n ast.Node, fn ast.Node, _ bool) {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return
		}
		if _, ok := isTimeFunc(pass, call, "Sleep"); !ok {
			return
		}
		if st.inBubble(fn) {
			return
		}
		if !allows.isAllowed(call.Pos()) {
			pass.Reportf(
				call.Pos(),
				"time.Sleep outside a testing/synctest bubble; wait on a channel, Eventually, or pkgs/ctxwait",
			)
		}
	})

	allows.reportUnused(pass)

	return nil, nil
}

func runWallClock(pass *analysis.Pass) (any, error) {
	pkgPath := pass.Pkg.Path()
	basePkg := strings.TrimSuffix(pkgPath, "_test")
	if !strings.HasPrefix(pkgPath, rootModulePrefix) ||
		basePkg == rootModulePrefix+"/modules/core/clock" ||
		strings.HasPrefix(pkgPath, rootModulePrefix+"/openfeature/provider_tests/go-integration-tests") ||
		strings.HasPrefix(pkgPath, rootModulePrefix+"/examples/full/client") {
		return nil, nil
	}

	allows := newAllowTracker(pass, "wallclock")
	st := analyzeSynctest(pass)

	walkWithEnclosing(pass, func(n ast.Node, fn ast.Node, _ bool) {
		if !isTestFile(pass, n.Pos()) {
			return
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return
		}
		if _, ok := isTimeFunc(pass, call, "Now"); !ok {
			return
		}
		if st.inBubble(fn) {
			return
		}
		if !allows.isAllowed(call.Pos()) {
			pass.Reportf(
				call.Pos(),
				"time.Now in non-synctest test; use clock.Now, clocktest.Instant, or a fixed time.Date",
			)
		}
	})

	allows.reportUnused(pass)

	return nil, nil
}

type nodeInfo struct {
	direct  bool
	callees []*types.Func
	lits    []*ast.FuncLit
}

type goRequireAnalyzer struct {
	pass     *analysis.Pass
	allows   *allowTracker
	byObj    map[*types.Func]*nodeInfo
	byLit    map[*ast.FuncLit]*nodeInfo
	localFn  map[*types.Var][]*ast.FuncLit
	localObj map[*types.Var][]*types.Func
	badObj   map[*types.Func]bool
	badLit   map[*ast.FuncLit]bool
}

func runGoRequire(pass *analysis.Pass) (any, error) {
	a := &goRequireAnalyzer{
		pass:     pass,
		allows:   newAllowTracker(pass, "gorequire"),
		byObj:    map[*types.Func]*nodeInfo{},
		byLit:    map[*ast.FuncLit]*nodeInfo{},
		localFn:  map[*types.Var][]*ast.FuncLit{},
		localObj: map[*types.Var][]*types.Func{},
		badObj:   map[*types.Func]bool{},
		badLit:   map[*ast.FuncLit]bool{},
	}

	a.collectAssigns()
	a.scanBodies()
	a.propagateBad()
	a.reportGoStmts()
	a.allows.reportUnused(pass)

	return nil, nil
}

func (a *goRequireAnalyzer) collectAssigns() {
	for _, f := range a.pass.Files {
		if !isTestFileObj(a.pass, f) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt:
				for i := 0; i < len(x.Lhs) && i < len(x.Rhs); i++ {
					a.recordAssign(x.Lhs[i], x.Rhs[i])
				}
			case *ast.ValueSpec:
				for i := 0; i < len(x.Names) && i < len(x.Values); i++ {
					a.recordAssign(x.Names[i], x.Values[i])
				}
			}

			return true
		})
	}
}

func (a *goRequireAnalyzer) recordAssign(lhs, rhs ast.Expr) {
	id, ok := lhs.(*ast.Ident)
	if !ok {
		return
	}
	v, ok := a.pass.TypesInfo.ObjectOf(id).(*types.Var)
	if !ok {
		return
	}
	switch r := rhs.(type) {
	case *ast.FuncLit:
		a.localFn[v] = append(a.localFn[v], r)
	case *ast.Ident:
		a.recordLocalFunc(v, r)
	case *ast.SelectorExpr:
		a.recordLocalFunc(v, r.Sel)
	}
}

func (a *goRequireAnalyzer) recordLocalFunc(v *types.Var, id *ast.Ident) {
	if fn, ok := a.pass.TypesInfo.Uses[id].(*types.Func); ok &&
		(fn.Pkg() == a.pass.Pkg || isRequireOrFatalFunc(fn)) {
		a.localObj[v] = append(a.localObj[v], fn)
	}
}

func (a *goRequireAnalyzer) scanBodies() {
	for _, f := range a.pass.Files {
		if !isTestFileObj(a.pass, f) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncDecl:
				if obj, ok := a.pass.TypesInfo.Defs[x.Name].(*types.Func); ok {
					a.byObj[obj] = a.scanBody(x.Body)
				}
			case *ast.FuncLit:
				a.byLit[x] = a.scanBody(x.Body)
			}

			return true
		})
	}
}

func (a *goRequireAnalyzer) scanBody(body *ast.BlockStmt) *nodeInfo {
	ni := &nodeInfo{}
	if body == nil {
		return ni
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit, *ast.GoStmt:
			// Nested FuncLit and GoStmt are analyzed separately.
			return false
		case *ast.CallExpr:
			a.recordBodyCall(ni, x)
		}

		return true
	})

	return ni
}

func (a *goRequireAnalyzer) recordBodyCall(ni *nodeInfo, x *ast.CallExpr) {
	if isRequireOrFatalCall(a.pass, x) {
		ni.direct = true
	}
	if lit, ok := x.Fun.(*ast.FuncLit); ok {
		ni.lits = append(ni.lits, lit)
	}
	if fn := calledLocalFunc(a.pass, x); fn != nil {
		ni.callees = append(ni.callees, fn)
	}
	if id, ok := x.Fun.(*ast.Ident); ok {
		if v, ok := a.pass.TypesInfo.Uses[id].(*types.Var); ok {
			ni.lits = append(ni.lits, a.localFn[v]...)
			ni.callees = append(ni.callees, a.localObj[v]...)
		}
	}
}

func (a *goRequireAnalyzer) propagateBad() {
	for obj, ni := range a.byObj {
		if ni.direct {
			a.badObj[obj] = true
		}
	}
	for lit, ni := range a.byLit {
		if ni.direct {
			a.badLit[lit] = true
		}
	}
	for a.propagateBadStep() {
	}
}

func (a *goRequireAnalyzer) propagateBadStep() bool {
	changed := false
	for obj, ni := range a.byObj {
		if !a.badObj[obj] && reachesBad(ni.callees, ni.lits, a.badObj, a.badLit) {
			a.badObj[obj] = true
			changed = true
		}
	}
	for lit, ni := range a.byLit {
		if !a.badLit[lit] && reachesBad(ni.callees, ni.lits, a.badObj, a.badLit) {
			a.badLit[lit] = true
			changed = true
		}
	}

	return changed
}

func (a *goRequireAnalyzer) reportGoStmts() {
	for _, f := range a.pass.Files {
		if !isTestFileObj(a.pass, f) {
			continue
		}
		ast.Inspect(f, a.inspectGoStmt)
	}
}

func (a *goRequireAnalyzer) inspectGoStmt(n ast.Node) bool {
	goStmt, ok := n.(*ast.GoStmt)
	if !ok {
		return true
	}
	if a.isBadGoCall(goStmt.Call) && !a.allows.isAllowed(goStmt.Pos()) {
		a.pass.Reportf(
			goStmt.Pos(),
			"goroutine calls testify require or testing fatal (directly or via helper); "+
				"use assert or send the error to the test goroutine",
		)
	}

	return true
}

func (a *goRequireAnalyzer) isBadGoCall(call *ast.CallExpr) bool {
	if isRequireOrFatalCall(a.pass, call) {
		return true
	}
	switch fun := call.Fun.(type) {
	case *ast.FuncLit:
		return a.badLit[fun]
	case *ast.Ident:
		if fn, ok := a.pass.TypesInfo.Uses[fun].(*types.Func); ok && a.badObj[fn] {
			return true
		}
		if v, ok := a.pass.TypesInfo.Uses[fun].(*types.Var); ok {
			return reachesBad(a.localObj[v], a.localFn[v], a.badObj, a.badLit)
		}
	case *ast.SelectorExpr:
		if fn, ok := a.pass.TypesInfo.Uses[fun.Sel].(*types.Func); ok && a.badObj[fn] {
			return true
		}
	}

	return false
}

func reachesBad(
	callees []*types.Func,
	lits []*ast.FuncLit,
	badObj map[*types.Func]bool,
	badLit map[*ast.FuncLit]bool,
) bool {
	for _, fn := range callees {
		if badObj[fn] || isRequireOrFatalFunc(fn) {
			return true
		}
	}
	for _, lit := range lits {
		if badLit[lit] {
			return true
		}
	}
	return false
}

func isRequireOrFatalCall(pass *analysis.Pass, call *ast.CallExpr) bool {
	return isRequireOrFatalFunc(calledFunc(pass, call))
}

func isRequireOrFatalFunc(fn *types.Func) bool {
	if fn == nil || fn.Pkg() == nil {
		return false
	}
	pkgPath := fn.Pkg().Path()
	if pkgPath == "github.com/stretchr/testify/require" {
		return true
	}
	if pkgPath == "testing" {
		switch fn.Name() {
		case "Fatal", "Fatalf", "FailNow":
			return true
		}
	}
	return false
}

func runErrText(pass *analysis.Pass) (any, error) {
	allows := newAllowTracker(pass, "errtext")

	for _, f := range pass.Files {
		if isTestFileObj(pass, f) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.BinaryExpr:
				if x.Op != token.EQL && x.Op != token.NEQ {
					return true
				}
				if isErrErrorCall(pass, x.X) || isErrErrorCall(pass, x.Y) {
					if !allows.isAllowed(x.Pos()) {
						pass.Reportf(
							x.Pos(),
							"error text comparison with %s; use errors.Is, errors.As, or a typed error",
							x.Op,
						)
					}
				}
			case *ast.CallExpr:
				fn := calledFunc(pass, x)
				if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != "strings" || len(x.Args) < 1 {
					return true
				}
				switch fn.Name() {
				case "Contains", "HasPrefix", "HasSuffix", "EqualFold":
					if isErrErrorCall(pass, x.Args[0]) && !allows.isAllowed(x.Pos()) {
						pass.Reportf(
							x.Pos(),
							"error text check with strings.%s; use errors.Is, errors.As, or a typed error",
							fn.Name(),
						)
					}
				}
			}
			return true
		})
	}

	allows.reportUnused(pass)

	return nil, nil
}

func isErrErrorCall(pass *analysis.Pass, expr ast.Expr) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Error" {
		return false
	}
	tv, ok := pass.TypesInfo.Types[sel.X]
	if !ok || tv.Type == nil {
		return false
	}
	errIface := types.Universe.Lookup("error").Type().Underlying().(*types.Interface)
	return types.Implements(tv.Type, errIface)
}
