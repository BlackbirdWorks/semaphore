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

func analyzeSynctest(pass *analysis.Pass) synctestInfo {
	info := synctestInfo{
		bubbleNodes: map[ast.Node]bool{},
		bubbleFuncs: map[*types.Func]bool{},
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

	var metas []*funcMeta
	byObj := map[*types.Func]*funcMeta{}
	byNode := map[ast.Node]*funcMeta{}
	localLit := map[*types.Var][]*ast.FuncLit{}
	funcDecls := map[*types.Func]*ast.FuncDecl{}
	localCalls := map[*types.Func][]*ast.CallExpr{}
	litCalls := map[*ast.FuncLit][]*ast.CallExpr{}
	varCalls := map[*types.Var][]*ast.CallExpr{}
	varUses := map[*types.Var]int{}
	varCalleeUses := map[*types.Var]int{}
	varAssignUses := map[*types.Var]int{}
	var varAssigns []varAssign
	var runCalls []*ast.CallExpr
	var synctestTestCBs []ast.Expr
	bubbleArgVars := map[*types.Var]bool{}

	// First pass: map local variables to assigned FuncLits/vars, collect local func decls/calls,
	// closure call sites, testing.Run calls, and synctest.Test/Run roots.
	for _, f := range pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.Ident:
				if v, ok := pass.TypesInfo.Uses[x].(*types.Var); ok {
					varUses[v]++
				}
			case *ast.FuncDecl:
				if obj, ok := pass.TypesInfo.Defs[x.Name].(*types.Func); ok {
					funcDecls[obj] = x
				}
			case *ast.AssignStmt:
				for i, lhs := range x.Lhs {
					id, ok := lhs.(*ast.Ident)
					if !ok {
						continue
					}
					if x.Tok == token.ASSIGN {
						if uv, ok := pass.TypesInfo.Uses[id].(*types.Var); ok {
							varAssignUses[uv]++
						}
					}
					if i >= len(x.Rhs) {
						continue
					}
					v, ok := pass.TypesInfo.ObjectOf(id).(*types.Var)
					if !ok {
						continue
					}
					switch rhs := x.Rhs[i].(type) {
					case *ast.FuncLit:
						localLit[v] = append(localLit[v], rhs)
					case *ast.Ident:
						if rv, ok := pass.TypesInfo.Uses[rhs].(*types.Var); ok {
							varAssigns = append(varAssigns, varAssign{lhs: v, rhs: rv})
						}
					}
				}
			case *ast.ValueSpec:
				for i, id := range x.Names {
					if i >= len(x.Values) {
						continue
					}
					v, ok := pass.TypesInfo.ObjectOf(id).(*types.Var)
					if !ok {
						continue
					}
					switch rhs := x.Values[i].(type) {
					case *ast.FuncLit:
						localLit[v] = append(localLit[v], rhs)
					case *ast.Ident:
						if rv, ok := pass.TypesInfo.Uses[rhs].(*types.Var); ok {
							varAssigns = append(varAssigns, varAssign{lhs: v, rhs: rv})
						}
					}
				}
			case *ast.CallExpr:
				if lit, ok := x.Fun.(*ast.FuncLit); ok {
					litCalls[lit] = append(litCalls[lit], x)
				} else if id, ok := x.Fun.(*ast.Ident); ok {
					if v, ok := pass.TypesInfo.Uses[id].(*types.Var); ok {
						varCalls[v] = append(varCalls[v], x)
						varCalleeUses[v]++
					}
				}
				if isSynctestEntry(pass, x) && len(x.Args) > 0 {
					arg := x.Args[len(x.Args)-1]
					switch a := arg.(type) {
					case *ast.FuncLit:
						info.bubbleNodes[a] = true
					case *ast.Ident:
						if v, ok := pass.TypesInfo.ObjectOf(a).(*types.Var); ok {
							bubbleArgVars[v] = true
						}
						if fn, ok := pass.TypesInfo.Uses[a].(*types.Func); ok && fn.Pkg() == pass.Pkg {
							info.bubbleFuncs[fn] = true
						}
					}
					if isSynctestTest(pass, x) {
						synctestTestCBs = append(synctestTestCBs, arg)
					}
				}
				if isTestingRunCall(pass, x) && len(x.Args) > 0 {
					runCalls = append(runCalls, x)
				}
				if fn := calledLocalFunc(pass, x); fn != nil {
					localCalls[fn] = append(localCalls[fn], x)
				}
			}
			return true
		})
	}

	escapedLits := map[*ast.FuncLit]bool{}
	for v, lits := range localLit {
		if varUses[v] != varCalleeUses[v]+varAssignUses[v] || len(lits) != 1 {
			for _, lit := range lits {
				escapedLits[lit] = true
			}
			continue
		}
		if calls := varCalls[v]; len(calls) > 0 {
			litCalls[lits[0]] = append(litCalls[lits[0]], calls...)
		}
	}

	for v := range bubbleArgVars {
		for _, lit := range localLit[v] {
			info.bubbleNodes[lit] = true
		}
	}

	// Track *testing.T / testing.TB variables that originate inside synctest.Test callbacks so
	// outer.Cleanup(...) called from inside a bubble is not treated as bubble code.
	bubbleTestVars := map[*types.Var]bool{}
	seedFirstParam := func(cb ast.Expr) {
		switch a := cb.(type) {
		case *ast.FuncLit:
			if pv := firstParamVar(pass, a.Type); pv != nil {
				bubbleTestVars[pv] = true
			}
		case *ast.Ident:
			if v, ok := pass.TypesInfo.Uses[a].(*types.Var); ok {
				for _, lit := range localLit[v] {
					if pv := firstParamVar(pass, lit.Type); pv != nil {
						bubbleTestVars[pv] = true
					}
				}
			}
			if fn, ok := pass.TypesInfo.Uses[a].(*types.Func); ok && fn.Pkg() == pass.Pkg {
				if decl := funcDecls[fn]; decl != nil {
					if pv := firstParamVar(pass, decl.Type); pv != nil {
						bubbleTestVars[pv] = true
					}
				}
			}
		}
	}
	for _, cb := range synctestTestCBs {
		seedFirstParam(cb)
	}

	changed := true
	for changed {
		changed = false
		for _, asgn := range varAssigns {
			if bubbleTestVars[asgn.rhs] && !bubbleTestVars[asgn.lhs] {
				bubbleTestVars[asgn.lhs] = true
				changed = true
			}
		}
		for _, rc := range runCalls {
			if !isBubbleTestReceiver(pass, rc, bubbleTestVars) {
				continue
			}
			before := len(bubbleTestVars)
			seedFirstParam(rc.Args[len(rc.Args)-1])
			if len(bubbleTestVars) > before {
				changed = true
			}
		}
		for fn, decl := range funcDecls {
			if decl.Name.IsExported() || decl.Type.Params == nil {
				continue
			}
			sites := localCalls[fn]
			if len(sites) == 0 {
				continue
			}
			if propagateParamVars(pass, decl.Type.Params, sites, bubbleTestVars) {
				changed = true
			}
		}
		for lit, sites := range litCalls {
			if escapedLits[lit] || lit.Type.Params == nil || len(sites) == 0 {
				continue
			}
			if propagateParamVars(pass, lit.Type.Params, sites, bubbleTestVars) {
				changed = true
			}
		}
	}

	// Collect all FuncDecl and FuncLit bodies in this package.
	collectMeta := func(node ast.Node, obj *types.Func, body *ast.BlockStmt) {
		if body == nil {
			return
		}
		m := &funcMeta{
			node:         node,
			obj:          obj,
			isRootBubble: info.bubbleNodes[node] || (obj != nil && info.bubbleFuncs[obj]),
		}
		if decl, ok := node.(*ast.FuncDecl); ok && isTestFile(pass, decl.Pos()) && isTopLevelEntry(decl) {
			m.isEntry = true
		}
		if decl, ok := node.(*ast.FuncDecl); ok && !isTestFile(pass, decl.Pos()) {
			// Non-test functions may be called from production code outside any bubble.
			if decl.Name.Name == "init" || decl.Name.IsExported() {
				m.isEntry = true
			}
		}

		// Inspect body without descending into nested FuncLits (they get their own meta),
		// except immediately invoked FuncLits (func(){...}()) and go/defer FuncLits inherit
		// the enclosing call graph via callLits.
		ast.Inspect(body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncLit:
				return false
			case *ast.CallExpr:
				if isSynctestWait(pass, x) {
					m.callsWait = true
				}
				// Stop descending into synctest.Test/Run's callback argument; it is a bubble root of its own.
				if isSynctestEntry(pass, x) {
					for i := 0; i < len(x.Args)-1; i++ {
						ast.Inspect(x.Args[i], func(sub ast.Node) bool {
							if sc, ok := sub.(*ast.CallExpr); ok {
								if fn := calledLocalFunc(pass, sc); fn != nil {
									m.callees = append(m.callees, fn)
								}
							}
							return true
						})
					}
					return false
				}
				// testing.Cleanup/Run only run inside the bubble when registered on a bubble-owned *testing.T/TB;
				// otherwise the callback runs outside (e.g. outer.Cleanup inside synctest.Test).
				if isTestingCallbackCall(pass, x) && len(x.Args) > 0 {
					arg := x.Args[len(x.Args)-1]
					if isBubbleTestReceiver(pass, x, bubbleTestVars) {
						recordCallback(pass, arg, localLit, &m.callLits, &m.callees)
					} else {
						recordCallback(pass, arg, localLit, &m.outerCallLits, &m.outerCallees)
					}
				} else if isGoroutineCallbackCall(pass, x) && len(x.Args) > 0 {
					recordCallback(pass, x.Args[len(x.Args)-1], localLit, &m.callLits, &m.callees)
				}
				if lit, ok := x.Fun.(*ast.FuncLit); ok {
					m.callLits = append(m.callLits, lit)
					return true
				}
				if id, ok := x.Fun.(*ast.Ident); ok {
					if v, ok := pass.TypesInfo.Uses[id].(*types.Var); ok {
						m.callLits = append(m.callLits, localLit[v]...)
					}
				}
				if fn := calledLocalFunc(pass, x); fn != nil {
					m.callees = append(m.callees, fn)
				}
			}
			return true
		})

		metas = append(metas, m)
		byNode[node] = m
		if obj != nil {
			byObj[obj] = m
		}
	}

	for _, f := range pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncDecl:
				obj, _ := pass.TypesInfo.Defs[x.Name].(*types.Func)
				collectMeta(x, obj, x.Body)
			case *ast.FuncLit:
				collectMeta(x, nil, x.Body)
			}
			return true
		})
	}

	// Mark direct bubble roots, functions calling synctest.Wait(), and callbacks registered on non-bubble tests.
	inBubble := map[*funcMeta]bool{}
	outside := map[*funcMeta]bool{}
	for _, m := range metas {
		if m.isRootBubble || m.callsWait {
			inBubble[m] = true
		}
		if m.isEntry && !m.isRootBubble && !m.callsWait {
			outside[m] = true
		}
		for _, fn := range m.outerCallees {
			if target := byObj[fn]; target != nil {
				outside[target] = true
			}
		}
		for _, lit := range m.outerCallLits {
			if target := byNode[lit]; target != nil {
				outside[target] = true
			}
		}
	}

	// Propagate inBubble and outside through the intra-package call graph.
	propagate := func(seed map[*funcMeta]bool) {
		changed := true
		for changed {
			changed = false
			for _, m := range metas {
				if !seed[m] {
					continue
				}
				for _, fn := range m.callees {
					if target := byObj[fn]; target != nil && !seed[target] {
						seed[target] = true
						changed = true
					}
				}
				for _, lit := range m.callLits {
					if target := byNode[lit]; target != nil && !seed[target] {
						seed[target] = true
						changed = true
					}
				}
			}
		}
	}

	propagate(inBubble)
	propagate(outside)

	// Recompute bubble set: reachable from a bubble (or calls synctest.Wait) and NOT reachable outside.
	for _, m := range metas {
		if inBubble[m] && !outside[m] {
			info.bubbleNodes[m.node] = true
			if m.obj != nil {
				info.bubbleFuncs[m.obj] = true
			}
		}
	}

	return info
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
