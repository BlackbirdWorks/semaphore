package idioms

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// synctestInfo identifies functions and closures that execute exclusively inside a testing/synctest bubble.
type synctestInfo struct {
	bubbleNodes map[ast.Node]bool
	bubbleFuncs map[*types.Func]bool
}

type funcMeta struct {
	node          ast.Node // *ast.FuncDecl or *ast.FuncLit
	obj           *types.Func
	isRootBubble  bool
	isEntry       bool
	callsWait     bool
	callees       []*types.Func
	callLits      []*ast.FuncLit
	outerCallees  []*types.Func
	outerCallLits []*ast.FuncLit
}

type varAssign struct {
	lhs *types.Var
	rhs *types.Var
}

type synctestAnalyzer struct {
	pass            *analysis.Pass
	info            synctestInfo
	metas           []*funcMeta
	byObj           map[*types.Func]*funcMeta
	byNode          map[ast.Node]*funcMeta
	localLit        map[*types.Var][]*ast.FuncLit
	funcDecls       map[*types.Func]*ast.FuncDecl
	localCalls      map[*types.Func][]*ast.CallExpr
	litCalls        map[*ast.FuncLit][]*ast.CallExpr
	varCalls        map[*types.Var][]*ast.CallExpr
	varUses         map[*types.Var]int
	varCalleeUses   map[*types.Var]int
	varAssignUses   map[*types.Var]int
	varAssigns      []varAssign
	runCalls        []*ast.CallExpr
	synctestTestCBs []ast.Expr
	bubbleArgVars   map[*types.Var]bool
	escapedLits     map[*ast.FuncLit]bool
	bubbleTestVars  map[*types.Var]bool
}

func newSynctestAnalyzer(pass *analysis.Pass) *synctestAnalyzer {
	return &synctestAnalyzer{
		pass: pass,
		info: synctestInfo{
			bubbleNodes: map[ast.Node]bool{},
			bubbleFuncs: map[*types.Func]bool{},
		},
		byObj:          map[*types.Func]*funcMeta{},
		byNode:         map[ast.Node]*funcMeta{},
		localLit:       map[*types.Var][]*ast.FuncLit{},
		funcDecls:      map[*types.Func]*ast.FuncDecl{},
		localCalls:     map[*types.Func][]*ast.CallExpr{},
		litCalls:       map[*ast.FuncLit][]*ast.CallExpr{},
		varCalls:       map[*types.Var][]*ast.CallExpr{},
		varUses:        map[*types.Var]int{},
		varCalleeUses:  map[*types.Var]int{},
		varAssignUses:  map[*types.Var]int{},
		bubbleArgVars:  map[*types.Var]bool{},
		escapedLits:    map[*ast.FuncLit]bool{},
		bubbleTestVars: map[*types.Var]bool{},
	}
}

func analyzeSynctest(pass *analysis.Pass) synctestInfo {
	a := newSynctestAnalyzer(pass)
	a.collectFirstPass()
	a.resolveEscapedLits()
	a.markBubbleArgLits()
	a.propagateBubbleTestVars()
	a.collectMetas()
	a.computeBubbleSet()

	return a.info
}

// collectFirstPass maps local variables to assigned FuncLits/vars and records decls, calls, and synctest roots.
func (a *synctestAnalyzer) collectFirstPass() {
	for _, f := range a.pass.Files {
		ast.Inspect(f, a.inspectNode)
	}
}

func (a *synctestAnalyzer) inspectNode(n ast.Node) bool {
	switch x := n.(type) {
	case *ast.Ident:
		if v, ok := a.pass.TypesInfo.Uses[x].(*types.Var); ok {
			a.varUses[v]++
		}
	case *ast.FuncDecl:
		if obj, ok := a.pass.TypesInfo.Defs[x.Name].(*types.Func); ok {
			a.funcDecls[obj] = x
		}
	case *ast.AssignStmt:
		a.recordAssignStmt(x)
	case *ast.ValueSpec:
		a.recordValueSpec(x)
	case *ast.CallExpr:
		a.recordCallExpr(x)
	}

	return true
}

func (a *synctestAnalyzer) recordAssignStmt(x *ast.AssignStmt) {
	for i, lhs := range x.Lhs {
		id, ok := lhs.(*ast.Ident)
		if !ok {
			continue
		}
		if x.Tok == token.ASSIGN {
			if uv, ok := a.pass.TypesInfo.Uses[id].(*types.Var); ok {
				a.varAssignUses[uv]++
			}
		}
		if i < len(x.Rhs) {
			a.recordVarRhs(id, x.Rhs[i])
		}
	}
}

func (a *synctestAnalyzer) recordValueSpec(x *ast.ValueSpec) {
	for i, id := range x.Names {
		if i < len(x.Values) {
			a.recordVarRhs(id, x.Values[i])
		}
	}
}

func (a *synctestAnalyzer) recordVarRhs(id *ast.Ident, rhsExpr ast.Expr) {
	v, ok := a.pass.TypesInfo.ObjectOf(id).(*types.Var)
	if !ok {
		return
	}
	switch rhs := rhsExpr.(type) {
	case *ast.FuncLit:
		a.localLit[v] = append(a.localLit[v], rhs)
	case *ast.Ident:
		if rv, ok := a.pass.TypesInfo.Uses[rhs].(*types.Var); ok {
			a.varAssigns = append(a.varAssigns, varAssign{lhs: v, rhs: rv})
		}
	}
}

func (a *synctestAnalyzer) recordCallExpr(x *ast.CallExpr) {
	if lit, ok := x.Fun.(*ast.FuncLit); ok {
		a.litCalls[lit] = append(a.litCalls[lit], x)
	} else if id, ok := x.Fun.(*ast.Ident); ok {
		if v, ok := a.pass.TypesInfo.Uses[id].(*types.Var); ok {
			a.varCalls[v] = append(a.varCalls[v], x)
			a.varCalleeUses[v]++
		}
	}
	if isSynctestEntry(a.pass, x) && len(x.Args) > 0 {
		a.recordSynctestEntry(x)
	}
	if isTestingRunCall(a.pass, x) && len(x.Args) > 0 {
		a.runCalls = append(a.runCalls, x)
	}
	if fn := calledLocalFunc(a.pass, x); fn != nil {
		a.localCalls[fn] = append(a.localCalls[fn], x)
	}
}

func (a *synctestAnalyzer) recordSynctestEntry(x *ast.CallExpr) {
	arg := x.Args[len(x.Args)-1]
	switch cb := arg.(type) {
	case *ast.FuncLit:
		a.info.bubbleNodes[cb] = true
	case *ast.Ident:
		if v, ok := a.pass.TypesInfo.ObjectOf(cb).(*types.Var); ok {
			a.bubbleArgVars[v] = true
		}
		if fn, ok := a.pass.TypesInfo.Uses[cb].(*types.Func); ok && fn.Pkg() == a.pass.Pkg {
			a.info.bubbleFuncs[fn] = true
		}
	}
	if isSynctestTest(a.pass, x) {
		a.synctestTestCBs = append(a.synctestTestCBs, arg)
	}
}

func (a *synctestAnalyzer) resolveEscapedLits() {
	for v, lits := range a.localLit {
		if a.varUses[v] != a.varCalleeUses[v]+a.varAssignUses[v] || len(lits) != 1 {
			for _, lit := range lits {
				a.escapedLits[lit] = true
			}
			continue
		}
		if calls := a.varCalls[v]; len(calls) > 0 {
			a.litCalls[lits[0]] = append(a.litCalls[lits[0]], calls...)
		}
	}
}

func (a *synctestAnalyzer) markBubbleArgLits() {
	for v := range a.bubbleArgVars {
		for _, lit := range a.localLit[v] {
			a.info.bubbleNodes[lit] = true
		}
	}
}

// propagateBubbleTestVars tracks *testing.T / testing.TB vars created inside synctest.Test callbacks so
// outer.Cleanup(...) called from inside a bubble is not treated as bubble code.
func (a *synctestAnalyzer) propagateBubbleTestVars() {
	for _, cb := range a.synctestTestCBs {
		a.seedFirstParam(cb)
	}
	for a.propagateBubbleTestStep() {
	}
}

func (a *synctestAnalyzer) seedFirstParam(cb ast.Expr) {
	switch arg := cb.(type) {
	case *ast.FuncLit:
		a.markFirstParam(arg.Type)
	case *ast.Ident:
		a.seedIdentFirstParam(arg)
	}
}

func (a *synctestAnalyzer) seedIdentFirstParam(arg *ast.Ident) {
	if v, ok := a.pass.TypesInfo.Uses[arg].(*types.Var); ok {
		for _, lit := range a.localLit[v] {
			a.markFirstParam(lit.Type)
		}
	}
	if fn, ok := a.pass.TypesInfo.Uses[arg].(*types.Func); ok && fn.Pkg() == a.pass.Pkg {
		if decl := a.funcDecls[fn]; decl != nil {
			a.markFirstParam(decl.Type)
		}
	}
}

func (a *synctestAnalyzer) markFirstParam(ft *ast.FuncType) {
	if pv := firstParamVar(a.pass, ft); pv != nil {
		a.bubbleTestVars[pv] = true
	}
}

func (a *synctestAnalyzer) propagateBubbleTestStep() bool {
	changed := a.propagateBubbleAssigns()
	if a.propagateBubbleRunCalls() {
		changed = true
	}
	if a.propagateBubbleDeclParams() {
		changed = true
	}
	if a.propagateBubbleLitParams() {
		changed = true
	}

	return changed
}

func (a *synctestAnalyzer) propagateBubbleAssigns() bool {
	changed := false
	for _, asgn := range a.varAssigns {
		if a.bubbleTestVars[asgn.rhs] && !a.bubbleTestVars[asgn.lhs] {
			a.bubbleTestVars[asgn.lhs] = true
			changed = true
		}
	}

	return changed
}

func (a *synctestAnalyzer) propagateBubbleRunCalls() bool {
	changed := false
	for _, rc := range a.runCalls {
		if !isBubbleTestReceiver(a.pass, rc, a.bubbleTestVars) {
			continue
		}
		before := len(a.bubbleTestVars)
		a.seedFirstParam(rc.Args[len(rc.Args)-1])
		if len(a.bubbleTestVars) > before {
			changed = true
		}
	}

	return changed
}

func (a *synctestAnalyzer) propagateBubbleDeclParams() bool {
	changed := false
	for fn, decl := range a.funcDecls {
		if decl.Name.IsExported() || decl.Type.Params == nil || len(a.localCalls[fn]) == 0 {
			continue
		}
		if propagateParamVars(a.pass, decl.Type.Params, a.localCalls[fn], a.bubbleTestVars) {
			changed = true
		}
	}

	return changed
}

func (a *synctestAnalyzer) propagateBubbleLitParams() bool {
	changed := false
	for lit, sites := range a.litCalls {
		if a.escapedLits[lit] || lit.Type.Params == nil || len(sites) == 0 {
			continue
		}
		if propagateParamVars(a.pass, lit.Type.Params, sites, a.bubbleTestVars) {
			changed = true
		}
	}

	return changed
}

func (a *synctestAnalyzer) collectMetas() {
	for _, f := range a.pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncDecl:
				obj, _ := a.pass.TypesInfo.Defs[x.Name].(*types.Func)
				a.collectMeta(x, obj, x.Body)
			case *ast.FuncLit:
				a.collectMeta(x, nil, x.Body)
			}

			return true
		})
	}
}

func (a *synctestAnalyzer) collectMeta(node ast.Node, obj *types.Func, body *ast.BlockStmt) {
	if body == nil {
		return
	}
	m := &funcMeta{
		node:         node,
		obj:          obj,
		isRootBubble: a.info.bubbleNodes[node] || (obj != nil && a.info.bubbleFuncs[obj]),
		isEntry:      a.isOutsideEntry(node),
	}

	// Inspect body without descending into nested FuncLits (they get their own meta),
	// except immediately invoked FuncLits and go/defer FuncLits inherit the enclosing call graph.
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.CallExpr:
			return a.inspectMetaCall(m, x)
		}

		return true
	})

	a.metas = append(a.metas, m)
	a.byNode[node] = m
	if obj != nil {
		a.byObj[obj] = m
	}
}

func (a *synctestAnalyzer) isOutsideEntry(node ast.Node) bool {
	decl, ok := node.(*ast.FuncDecl)
	if !ok {
		return false
	}
	if isTestFile(a.pass, decl.Pos()) {
		return isTopLevelEntry(decl)
	}

	// Non-test functions may be called from production code outside any bubble.
	return decl.Name.Name == "init" || decl.Name.IsExported()
}

func (a *synctestAnalyzer) inspectMetaCall(m *funcMeta, x *ast.CallExpr) bool {
	if isSynctestWait(a.pass, x) {
		m.callsWait = true
	}
	// Stop descending into synctest.Test/Run's callback argument; it is a bubble root of its own.
	if isSynctestEntry(a.pass, x) {
		a.recordSynctestPreArgs(m, x)

		return false
	}
	a.recordMetaCallback(m, x)
	if lit, ok := x.Fun.(*ast.FuncLit); ok {
		m.callLits = append(m.callLits, lit)

		return true
	}
	if id, ok := x.Fun.(*ast.Ident); ok {
		if v, ok := a.pass.TypesInfo.Uses[id].(*types.Var); ok {
			m.callLits = append(m.callLits, a.localLit[v]...)
		}
	}
	if fn := calledLocalFunc(a.pass, x); fn != nil {
		m.callees = append(m.callees, fn)
	}

	return true
}

func (a *synctestAnalyzer) recordSynctestPreArgs(m *funcMeta, x *ast.CallExpr) {
	for i := 0; i < len(x.Args)-1; i++ {
		ast.Inspect(x.Args[i], func(sub ast.Node) bool {
			if sc, ok := sub.(*ast.CallExpr); ok {
				if fn := calledLocalFunc(a.pass, sc); fn != nil {
					m.callees = append(m.callees, fn)
				}
			}

			return true
		})
	}
}

func (a *synctestAnalyzer) recordMetaCallback(m *funcMeta, x *ast.CallExpr) {
	if len(x.Args) == 0 {
		return
	}
	arg := x.Args[len(x.Args)-1]
	// testing.Cleanup/Run only run inside the bubble when registered on a bubble-owned *testing.T/TB.
	if isTestingCallbackCall(a.pass, x) {
		if isBubbleTestReceiver(a.pass, x, a.bubbleTestVars) {
			recordCallback(a.pass, arg, a.localLit, &m.callLits, &m.callees)
		} else {
			recordCallback(a.pass, arg, a.localLit, &m.outerCallLits, &m.outerCallees)
		}

		return
	}
	if isGoroutineCallbackCall(a.pass, x) {
		recordCallback(a.pass, arg, a.localLit, &m.callLits, &m.callees)
	}
}

func (a *synctestAnalyzer) computeBubbleSet() {
	inBubble := map[*funcMeta]bool{}
	outside := map[*funcMeta]bool{}
	for _, m := range a.metas {
		if m.isRootBubble || m.callsWait {
			inBubble[m] = true
		}
		if m.isEntry && !m.isRootBubble && !m.callsWait {
			outside[m] = true
		}
		a.markTargets(outside, m.outerCallees, m.outerCallLits)
	}

	a.propagate(inBubble)
	a.propagate(outside)

	// Recompute bubble set: reachable from a bubble (or calls synctest.Wait) and NOT reachable outside.
	for _, m := range a.metas {
		if inBubble[m] && !outside[m] {
			a.info.bubbleNodes[m.node] = true
			if m.obj != nil {
				a.info.bubbleFuncs[m.obj] = true
			}
		}
	}
}

func (a *synctestAnalyzer) propagate(seed map[*funcMeta]bool) {
	changed := true
	for changed {
		changed = false
		for _, m := range a.metas {
			if seed[m] && a.markTargets(seed, m.callees, m.callLits) {
				changed = true
			}
		}
	}
}

func (a *synctestAnalyzer) markTargets(
	seed map[*funcMeta]bool, callees []*types.Func, callLits []*ast.FuncLit,
) bool {
	changed := false
	for _, fn := range callees {
		if target := a.byObj[fn]; target != nil && !seed[target] {
			seed[target] = true
			changed = true
		}
	}
	for _, lit := range callLits {
		if target := a.byNode[lit]; target != nil && !seed[target] {
			seed[target] = true
			changed = true
		}
	}

	return changed
}

func isTopLevelEntry(decl *ast.FuncDecl) bool {
	if decl.Recv != nil {
		return false
	}
	name := decl.Name.Name
	return name == "init" ||
		strings.HasPrefix(name, "Test") ||
		strings.HasPrefix(name, "Benchmark") ||
		strings.HasPrefix(name, "Fuzz") ||
		strings.HasPrefix(name, "Example")
}

func (s synctestInfo) inBubble(enclosing ast.Node) bool {
	return enclosing != nil && s.bubbleNodes[enclosing]
}

func isSynctestEntry(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != "testing/synctest" {
		return false
	}
	return fn.Name() == "Test" || fn.Name() == "Run"
}

func isSynctestWait(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	return fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == "testing/synctest" && fn.Name() == "Wait"
}

func isSynctestTest(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	return fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == "testing/synctest" && fn.Name() == "Test"
}

func isTestingRunCall(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	return fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == "testing" && fn.Name() == "Run"
}

func isTestingCallbackCall(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	return fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == "testing" &&
		(fn.Name() == "Run" || fn.Name() == "Cleanup")
}

func isGoroutineCallbackCall(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	if fn == nil || fn.Pkg() == nil {
		return false
	}
	switch fn.Pkg().Path() {
	case "sync":
		return fn.Name() == "Go"
	case "context", "time":
		return fn.Name() == "AfterFunc"
	default:
		return false
	}
}

func isBubbleTestReceiver(pass *analysis.Pass, call *ast.CallExpr, bubbleTestVars map[*types.Var]bool) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	v, ok := pass.TypesInfo.Uses[id].(*types.Var)
	return ok && bubbleTestVars[v]
}

func firstParamVar(pass *analysis.Pass, ft *ast.FuncType) *types.Var {
	if ft == nil || ft.Params == nil || len(ft.Params.List) == 0 || len(ft.Params.List[0].Names) == 0 {
		return nil
	}
	v, _ := pass.TypesInfo.Defs[ft.Params.List[0].Names[0]].(*types.Var)
	return v
}

func flattenParamVars(pass *analysis.Pass, fields *ast.FieldList) []*types.Var {
	var out []*types.Var
	for _, field := range fields.List {
		if _, isVariadic := field.Type.(*ast.Ellipsis); isVariadic {
			break
		}
		if len(field.Names) == 0 {
			out = append(out, nil)
			continue
		}
		for _, name := range field.Names {
			v, _ := pass.TypesInfo.Defs[name].(*types.Var)
			out = append(out, v)
		}
	}
	return out
}

func propagateParamVars(
	pass *analysis.Pass,
	fields *ast.FieldList,
	sites []*ast.CallExpr,
	bubbleTestVars map[*types.Var]bool,
) bool {
	changed := false
	for i, pv := range flattenParamVars(pass, fields) {
		if pv == nil || bubbleTestVars[pv] {
			continue
		}
		allBubble := true
		for _, site := range sites {
			if i >= len(site.Args) {
				allBubble = false
				break
			}
			id, ok := site.Args[i].(*ast.Ident)
			if !ok {
				allBubble = false
				break
			}
			av, ok := pass.TypesInfo.Uses[id].(*types.Var)
			if !ok || !bubbleTestVars[av] {
				allBubble = false
				break
			}
		}
		if allBubble {
			bubbleTestVars[pv] = true
			changed = true
		}
	}
	return changed
}

func recordCallback(
	pass *analysis.Pass,
	arg ast.Expr,
	localLit map[*types.Var][]*ast.FuncLit,
	lits *[]*ast.FuncLit,
	callees *[]*types.Func,
) {
	switch a := arg.(type) {
	case *ast.FuncLit:
		*lits = append(*lits, a)
	case *ast.Ident:
		if v, ok := pass.TypesInfo.Uses[a].(*types.Var); ok {
			*lits = append(*lits, localLit[v]...)
		}
		if fn, ok := pass.TypesInfo.Uses[a].(*types.Func); ok && fn.Pkg() == pass.Pkg {
			*callees = append(*callees, fn)
		}
	case *ast.SelectorExpr:
		if fn, ok := pass.TypesInfo.Uses[a.Sel].(*types.Func); ok && fn.Pkg() == pass.Pkg {
			*callees = append(*callees, fn)
		}
	}
}

func calledFunc(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		fn, _ := pass.TypesInfo.Uses[fun].(*types.Func)
		return fn
	case *ast.SelectorExpr:
		fn, _ := pass.TypesInfo.Uses[fun.Sel].(*types.Func)
		return fn
	default:
		return nil
	}
}

func calledLocalFunc(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	fn := calledFunc(pass, call)
	if fn == nil || fn.Pkg() != pass.Pkg {
		return nil
	}
	return fn
}

// walkWithEnclosing visits every AST node in pass.Files, tracking the innermost enclosing *ast.FuncDecl/*ast.FuncLit
// and whether the node is directly inside a for/range loop (reset at FuncLit boundaries).
func walkWithEnclosing(pass *analysis.Pass, visit func(n ast.Node, fn ast.Node, inLoop bool)) {
	var walk func(n ast.Node, fn ast.Node, inLoop bool)
	walk = func(n ast.Node, fn ast.Node, inLoop bool) {
		if n == nil {
			return
		}
		ast.Inspect(n, func(cur ast.Node) bool {
			if cur == nil {
				return false
			}
			switch x := cur.(type) {
			case *ast.FuncDecl:
				if x.Body != nil {
					walk(x.Body, x, false)
				}
				return false
			case *ast.FuncLit:
				visit(x, fn, inLoop)
				if x.Body != nil {
					walk(x.Body, x, false)
				}
				return false
			case *ast.ForStmt:
				visit(x, fn, inLoop)
				if x.Init != nil {
					walk(x.Init, fn, inLoop)
				}
				if x.Cond != nil {
					walk(x.Cond, fn, true)
				}
				if x.Post != nil {
					walk(x.Post, fn, true)
				}
				if x.Body != nil {
					walk(x.Body, fn, true)
				}
				return false
			case *ast.RangeStmt:
				visit(x, fn, inLoop)
				if x.X != nil {
					walk(x.X, fn, inLoop)
				}
				if x.Body != nil {
					walk(x.Body, fn, true)
				}
				return false
			default:
				visit(cur, fn, inLoop)
				return true
			}
		})
	}

	for _, f := range pass.Files {
		for _, decl := range f.Decls {
			if fd, ok := decl.(*ast.FuncDecl); ok {
				walk(fd, fd, false)
			}
		}
	}
}

func isExemptTimePkg(pkgPath string) bool {
	base := strings.TrimSuffix(pkgPath, "_test")
	return base == "github.com/blackbirdworks/semaphore/pkgs/poller" ||
		base == "github.com/blackbirdworks/semaphore/pkgs/ctxwait"
}

func isTimeFunc(pass *analysis.Pass, call *ast.CallExpr, names ...string) (string, bool) {
	fn := calledFunc(pass, call)
	if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != "time" {
		return "", false
	}
	sig, ok := fn.Type().(*types.Signature)
	if !ok || sig.Recv() != nil {
		return "", false
	}
	for _, name := range names {
		if fn.Name() == name {
			return name, true
		}
	}
	return "", false
}

func isTimerReset(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	if fn == nil || fn.Name() != "Reset" || fn.Pkg() == nil || fn.Pkg().Path() != "time" {
		return false
	}
	sig, ok := fn.Type().(*types.Signature)
	if !ok || sig.Recv() == nil {
		return false
	}
	recv := sig.Recv().Type()
	if ptr, ok := recv.(*types.Pointer); ok {
		recv = ptr.Elem()
	}
	named, ok := recv.(*types.Named)
	return ok && named.Obj() != nil && named.Obj().Pkg() != nil &&
		named.Obj().Pkg().Path() == "time" && named.Obj().Name() == "Timer"
}
