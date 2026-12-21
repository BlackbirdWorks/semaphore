package idioms

import (
	"go/ast"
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
		node         ast.Node // *ast.FuncDecl or *ast.FuncLit
		obj          *types.Func
		isRootBubble bool
		isEntry      bool
		callsWait    bool
		callees      []*types.Func
		callLits     []*ast.FuncLit
	}

	var metas []*funcMeta
	byObj := map[*types.Func]*funcMeta{}
	byNode := map[ast.Node]*funcMeta{}
	localLit := map[*types.Var][]*ast.FuncLit{}
	bubbleArgVars := map[*types.Var]bool{}

	// First pass: map local variables to assigned FuncLits and find synctest.Test/Run roots.
	for _, f := range pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt:
				for i, lhs := range x.Lhs {
					if i >= len(x.Rhs) {
						continue
					}
					id, ok := lhs.(*ast.Ident)
					if !ok {
						continue
					}
					v, ok := pass.TypesInfo.ObjectOf(id).(*types.Var)
					if !ok {
						continue
					}
					if lit, ok := x.Rhs[i].(*ast.FuncLit); ok {
						localLit[v] = append(localLit[v], lit)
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
					if lit, ok := x.Values[i].(*ast.FuncLit); ok {
						localLit[v] = append(localLit[v], lit)
					}
				}
			case *ast.CallExpr:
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
				}
			}
			return true
		})
	}

	for v := range bubbleArgVars {
		for _, lit := range localLit[v] {
			info.bubbleNodes[lit] = true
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
				// t.Cleanup, wg.Go, and AfterFunc run in the caller's bubble (testing/synctest.Test runs T.Cleanup
				// inside the bubble). Following t.Run also propagates non-bubble context to shared helpers.
				if isSameContextCallbackCall(pass, x) && len(x.Args) > 0 {
					switch a := x.Args[len(x.Args)-1].(type) {
					case *ast.FuncLit:
						m.callLits = append(m.callLits, a)
					case *ast.Ident:
						if v, ok := pass.TypesInfo.Uses[a].(*types.Var); ok {
							m.callLits = append(m.callLits, localLit[v]...)
						}
						if fn, ok := pass.TypesInfo.Uses[a].(*types.Func); ok && fn.Pkg() == pass.Pkg {
							m.callees = append(m.callees, fn)
						}
					case *ast.SelectorExpr:
						if fn, ok := pass.TypesInfo.Uses[a.Sel].(*types.Func); ok && fn.Pkg() == pass.Pkg {
							m.callees = append(m.callees, fn)
						}
					}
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

	// Mark direct bubble roots and functions calling synctest.Wait().
	inBubble := map[*funcMeta]bool{}
	outside := map[*funcMeta]bool{}
	for _, m := range metas {
		if m.isRootBubble || m.callsWait {
			inBubble[m] = true
		}
		if m.isEntry && !m.isRootBubble && !m.callsWait {
			outside[m] = true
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

func isSameContextCallbackCall(pass *analysis.Pass, call *ast.CallExpr) bool {
	fn := calledFunc(pass, call)
	if fn == nil || fn.Pkg() == nil {
		return false
	}
	switch fn.Pkg().Path() {
	case "testing":
		return fn.Name() == "Run" || fn.Name() == "Cleanup"
	case "sync":
		return fn.Name() == "Go"
	case "context", "time":
		return fn.Name() == "AfterFunc"
	default:
		return false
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
