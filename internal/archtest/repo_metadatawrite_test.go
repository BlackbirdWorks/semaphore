package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The metadata map of an evaluation answer is built once for its flag, when the flag is validated, and shared by every
// answer (modules/core/flagdef/outcome_metadata.go): it is READ-ONLY. Code that adds or deletes a key copies the map
// first (flagstate.CopyMetadata, flagdef.CloneMetadata) and writes into the copy.
//
// The guard is syntactic. A name is the metadata of an answer when it is: a selector named Metadata, a call of a method
// named GetMetadata, an identifier named metadata, a variable that the function assigned from such a name (aliases of
// aliases follow, in any order), or one of those under a star or parentheses (the metadata of a flag is a pointer to a
// map). A WRITE is: an index assignment or an increment on such a name; delete or clear of it; maps.Copy, maps.Insert,
// maps.DeleteFunc with it as destination; and a HAND-OFF, which passes it as an argument to a function that is not
// known to only read (see fileScope.isReadOnlyFunc), because the callee may write into it under any parameter name.
//
// What this does not catch: a map reached through a name that is none of the above (a field with another name that was
// assigned from the metadata in another function, a map received from a channel or a struct of another type), a write
// through an interface method, and a hand-off through a function value. Those are caught by the race tests of the
// library and the relay (metadata_nested_test.go, the parity corpus).

// metadataWrite is one write into an answer's metadata.
type metadataWrite struct {
	kind string
	line int
}

// metadataWriteCount counts the writes into the metadata of an answer in one file.
func metadataWriteCount(t *testing.T, path string, src any) int {
	t.Helper()

	return len(metadataWritesIn(t, path, src))
}

// metadataWritesIn lists the writes into the metadata of an answer in one file.
func metadataWritesIn(t *testing.T, path string, src any) []metadataWrite {
	t.Helper()

	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	var writes []metadataWrite

	scope := newFileScope(path, file)

	for _, decl := range file.Decls {
		fn, isFunc := decl.(*ast.FuncDecl)
		if !isFunc || fn.Body == nil {
			continue
		}

		for _, w := range writesInFunction(fn, scope) {
			writes = append(writes, metadataWrite{kind: w.kind, line: fset.Position(w.pos).Line})
		}
	}

	return writes
}

const (
	metadataName       = "Metadata"
	metadataGetterName = "GetMetadata"
	metadataLocalName  = "metadata"
	deleteBuiltin      = "delete"
	clearBuiltin       = "clear"
	mapsPackage        = "maps"
)

// isMapsWriter tells whether the function of package maps writes into its first argument.
func isMapsWriter(name string) bool {
	return name == "Copy" || name == "Insert" || name == "DeleteFunc"
}

const (
	flagstatePath = "github.com/blackbirdworks/semaphore/internal/flagstate"
	flagdefPath   = "github.com/blackbirdworks/semaphore/modules/core/flagdef"
	helperPath    = "github.com/blackbirdworks/semaphore/internal/relay/helper"
	objectWriter  = "ObjectWriter"
)

// readOnlyFuncs are the functions that a metadata map may be passed to, by the import path of their package: they read
// the map or copy it.
func readOnlyFuncs() map[string][]string {
	return map[string][]string{
		"maps":        {"Clone", "Keys", "Values", "Equal", "All"},
		"fmt":         {"Sprintf", "Errorf"},
		flagstatePath: {"CopyMetadata"},
		flagdefPath:   {"CloneMetadata", "CloneSharedMetadata"},
		jsonkitPath:   {"AppendMap", "EstimateMapBytes", "EstimateValueBytes"},
		// reads the keys that the operator chose for the span of the evaluation, never writes the map (see the allow
		// list entry of internal/relay/helper/span.go)
		helperPath: {"SpanFlagAttributes"},
	}
}

// ownPackageDirs are the directories of the packages in readOnlyFuncs that are in the repository: a call of one of
// their functions without a qualifier is a call of the function of that package only in a file of that directory.
func ownPackageDirs() map[string]string {
	return map[string]string{
		flagstatePath: "internal/flagstate",
		flagdefPath:   "modules/core/flagdef",
		helperPath:    "internal/relay/helper",
		jsonkitPath:   "pkgs/jsonkit",
	}
}

// fileScope is what the scan knows of the file around a function: the packages it imports and its directory. A callee
// is known by the package or the type it comes from, never by its name alone: a local function named like a read-only
// one is not read-only.
type fileScope struct {
	imports map[string]importedPackage
	dir     string
}

type importedPackage struct {
	path string
	// aliased: the file names the import (`other "maps"`). An aliased import of a package is refused, not resolved: the
	// call is not read-only, and a finding tells the author to import the package under its own name.
	aliased bool
}

func newFileScope(path string, file *ast.File) fileScope {
	scope := fileScope{imports: map[string]importedPackage{}, dir: filepath.ToSlash(filepath.Dir(path))}

	for _, spec := range file.Imports {
		importPath := strings.Trim(spec.Path.Value, "\"`")
		base := importPath[strings.LastIndex(importPath, "/")+1:]
		name, aliased := base, false

		if spec.Name != nil {
			name, aliased = spec.Name.Name, spec.Name.Name != base
		}

		scope.imports[name] = importedPackage{path: importPath, aliased: aliased}
	}

	return scope
}

// isReadOnlyFunc tells whether the call is of a function in readOnlyFuncs: len and cap, or a function of such a package
// reached through its own import name, or called without a qualifier from a file of that package.
func (s fileScope) isReadOnlyFunc(name, qualifier string) bool {
	if qualifier == "" && (name == "len" || name == "cap") {
		return true
	}

	if qualifier == "" {
		for path, dir := range ownPackageDirs() {
			if (s.dir == dir || strings.HasSuffix(s.dir, "/"+dir)) && slices.Contains(readOnlyFuncs()[path], name) {
				return true
			}
		}

		return false
	}

	pkg, ok := s.imports[qualifier]

	return ok && !pkg.aliased && slices.Contains(readOnlyFuncs()[pkg.path], name)
}

// isObjectWriterType tells whether the type expression is flagstate.ObjectWriter or a pointer to it.
func (s fileScope) isObjectWriterType(expr ast.Expr) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}

	switch typed := expr.(type) {
	case *ast.SelectorExpr:
		x, ok := typed.X.(*ast.Ident)
		if !ok {
			return false
		}

		pkg := s.imports[x.Name]

		return typed.Sel.Name == objectWriter && pkg.path == flagstatePath && !pkg.aliased
	case *ast.Ident:
		return typed.Name == objectWriter && strings.HasSuffix(s.dir, ownPackageDirs()[flagstatePath])
	default:
		return false
	}
}

// writersIn finds the variables of the function that are a flagstate.ObjectWriter, the encoder of the response, whose
// Any method only encodes the value it is given: the parameters of that type, and the variables assigned from
// flagstate.NewObjectWriter.
func (s fileScope) writersIn(decl *ast.FuncDecl) map[string]bool {
	writers := map[string]bool{}

	if decl.Type.Params != nil {
		for _, field := range decl.Type.Params.List {
			if !s.isObjectWriterType(field.Type) {
				continue
			}

			for _, name := range field.Names {
				writers[name.Name] = true
			}
		}
	}

	ast.Inspect(decl.Body, func(node ast.Node) bool {
		if assign, ok := node.(*ast.AssignStmt); ok && len(assign.Lhs) == len(assign.Rhs) {
			for i, right := range assign.Rhs {
				if left, isIdent := assign.Lhs[i].(*ast.Ident); isIdent && s.makesObjectWriter(right) {
					writers[left.Name] = true
				}
			}
		}

		return true
	})

	return writers
}

// makesObjectWriter tells whether the expression is a call of flagstate.NewObjectWriter.
func (s fileScope) makesObjectWriter(expr ast.Expr) bool {
	call, isCall := expr.(*ast.CallExpr)
	if !isCall {
		return false
	}

	name, qualifier := calleeName(call)
	if name != "NewObjectWriter" {
		return false
	}

	pkg, imported := s.imports[qualifier]

	return (imported && pkg.path == flagstatePath && !pkg.aliased) ||
		(qualifier == "" && strings.HasSuffix(s.dir, ownPackageDirs()[flagstatePath]))
}

type foundWrite struct {
	kind string
	pos  token.Pos
}

// writesInFunction lists the writes into a metadata map in one function (its closures included).
func writesInFunction(decl *ast.FuncDecl, scope fileScope) []foundWrite {
	aliases := aliasesIn(decl)
	writers := scope.writersIn(decl)

	var found []foundWrite

	ast.Inspect(decl.Body, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.AssignStmt:
			for _, left := range typed.Lhs {
				if isMetadataIndex(left, aliases) {
					found = append(found, foundWrite{"an assignment to an element", left.Pos()})
				}
			}
		case *ast.IncDecStmt:
			if isMetadataIndex(typed.X, aliases) {
				found = append(found, foundWrite{"an increment of an element", typed.Pos()})
			}
		case *ast.CallExpr:
			if kind := metadataCallKind(typed, aliases, scope, writers); kind != "" {
				found = append(found, foundWrite{kind, typed.Pos()})
			}
		}

		return true
	})

	return found
}

// aliasesIn finds the variables of the function that hold the metadata map of an answer, aliases of aliases included.
// The passes go to a fixed point: `n := m` before `m := r.Metadata` in the text is still an alias of an alias.
func aliasesIn(decl *ast.FuncDecl) map[string]bool {
	aliases := map[string]bool{}

	// every pass either adds an alias or ends the loop, and a function names finitely many identifiers
	for before := -1; before != len(aliases); {
		before = len(aliases)

		ast.Inspect(decl.Body, func(node ast.Node) bool {
			switch typed := node.(type) {
			case *ast.AssignStmt:
				rememberAliases(typed.Lhs, typed.Rhs, aliases)
			case *ast.ValueSpec:
				names := make([]ast.Expr, len(typed.Names))
				for i, name := range typed.Names {
					names[i] = name
				}

				rememberAliases(names, typed.Values, aliases)
			}

			return true
		})
	}

	return aliases
}

// rememberAliases records the variables that the assignment makes an alias of the metadata map.
func rememberAliases(lhs, rhs []ast.Expr, aliases map[string]bool) {
	for i, left := range lhs {
		if ident, ok := left.(*ast.Ident); ok && i < len(rhs) && isMetadataName(rhs[i], aliases) {
			aliases[ident.Name] = true
		}
	}
}

// isMetadataName tells whether the expression names the metadata map of an answer.
func isMetadataName(expr ast.Expr, aliases map[string]bool) bool {
	switch typed := expr.(type) {
	case *ast.SelectorExpr:
		return typed.Sel.Name == metadataName
	case *ast.Ident:
		return typed.Name == metadataLocalName || aliases[typed.Name]
	case *ast.StarExpr:
		return isMetadataName(typed.X, aliases)
	case *ast.ParenExpr:
		return isMetadataName(typed.X, aliases)
	case *ast.CallExpr:
		sel, ok := typed.Fun.(*ast.SelectorExpr)

		return ok && sel.Sel.Name == metadataGetterName
	default:
		return false
	}
}

// isMetadataIndex tells whether the expression is an element of the metadata map of an answer.
func isMetadataIndex(expr ast.Expr, aliases map[string]bool) bool {
	index, ok := expr.(*ast.IndexExpr)

	return ok && isMetadataName(index.X, aliases)
}

// calleeName is the name of the function that a call names: the last element of its selector.
func calleeName(call *ast.CallExpr) (string, string) {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name, ""
	case *ast.SelectorExpr:
		if x, ok := fun.X.(*ast.Ident); ok {
			return fun.Sel.Name, x.Name
		}

		return fun.Sel.Name, ""
	default:
		return "", ""
	}
}

// metadataCallKind tells how a call writes into the metadata of an answer, or "" when it does not.
func metadataCallKind(
	call *ast.CallExpr, aliases map[string]bool, scope fileScope, writers map[string]bool,
) string {
	name, pkg := calleeName(call)

	if direct, isWriter := directWriterKind(call, name, pkg, aliases); isWriter {
		return direct
	}

	if scope.isReadOnlyFunc(name, pkg) || (name == "Any" && writers[pkg]) {
		return ""
	}

	for _, arg := range call.Args {
		if isMetadataName(arg, aliases) {
			return "the map handed to " + name + " (which may write it)"
		}
	}

	return ""
}

// directWriterKind handles the calls that are known to write into their first argument (delete, clear, and the
// writers of package maps): the second result is true for them, and the first is "" when the first argument is not
// the metadata.
func directWriterKind(call *ast.CallExpr, name, pkg string, aliases map[string]bool) (string, bool) {
	var text string

	switch {
	case pkg == "" && (name == deleteBuiltin || name == clearBuiltin):
		text = name + " of the map"
	case pkg == mapsPackage && isMapsWriter(name):
		text = "maps." + name + " into the map"
	default:
		return "", false
	}

	if len(call.Args) > 0 && isMetadataName(call.Args[0], aliases) {
		return text, true
	}

	return "", true
}

const (
	reasonFreshCopy = "writes into a copy that the function made itself (flagstate.CopyMetadata) for this answer"
	reasonReads     = "hands the map to a function that only reads it (encodes it, compares it, tests its values)"
	reasonCopies    = "hands the map to a function that copies it before it writes"
	reasonUnrelated = "the metadata of something else than an answer (a blob, a client configuration)"
)

// metadataWriteAllowList is every write into, or hand-off of, an answer's metadata map in product code, with the reason
// it is safe.
func metadataWriteAllowList() []readAllAllowed {
	return []readAllAllowed{
		{File: "exporter/bigqueryexporter/exporter.go", Count: 1, Reason: reasonReads + " (jsonString)"},
		{File: "exporter/redshiftexporter/exporter.go", Count: 2, Reason: reasonReads + " (Marshal, string)"},
		{
			File: "internal/flagstate/flag_state.go", Count: 3,
			Reason: reasonCopies + " (WithSegmentStatus, WithDefaultRule), and the write into each fresh copy",
		},
		{
			File:  "internal/relay/helper/span.go",
			Count: 1,
			Reason: reasonReads + " (spanattr.Set.Record reads the configured keys; the pkgs/spanattr tests assert the " +
				"map is unchanged)",
		},
		{File: "internal/relay/events/build_kafka.go", Count: 1, Reason: reasonUnrelated + " (Kafka)"},
		{
			File: "internal/relay/flagruntime/evaluator.go", Count: 6,
			Reason: reasonFreshCopy + " (ResponseMetadata, 3), " + reasonCopies + " (dropCacheableKeys, 3)",
		},
		{
			File: "internal/relay/flagsource/objectstore/azurestore/list.go", Count: 1,
			Reason: reasonUnrelated + " (blob metadata)",
		},
		{
			File: "internal/relay/handler/ofrep/evaluate.go", Count: 9,
			Reason: reasonFreshCopy + " (singleMetadata, 2); " + reasonReads + " (relayKeysOnly); " + reasonCopies +
				" (WithSegmentStatus, WithDefaultRule, 2); documentMetadata deletes only from a map that its caller owns (3)",
		},
		{
			File: "internal/relay/handler/ofrep/metadata.go", Count: 1,
			Reason: "documentMetadata deletes only from a map that its caller owns (own is set after a copy)",
		},
		{
			File: "internal/relay/handler/semaphore/flag_eval.go", Count: 1,
			Reason: reasonCopies + " (WithSegmentStatus)",
		},
		{
			File:   "internal/relay/model/ofrep_bulk_success_response.go",
			Count:  2,
			Reason: reasonReads + " (writeResult, appendOFREPItem)",
		},
		{
			File:   "internal/relay/model/ofrep_success_response.go",
			Count:  3,
			Reason: reasonReads + " (writeResult, estimateOFREPItemBytes, appendOFREPItem)",
		},
		{File: "modules/core/flagdef/internal_flag_copy.go", Count: 1, Reason: reasonCopies + " (copyMetadata)"},
		{
			File: "modules/core/flagdef/metadata_constructor.go", Count: 1,
			Reason: "adds the rule name to the clone it just made (the fallback of a flag that was not validated)",
		},
		{
			File: "modules/core/flagdef/outcome_metadata.go", Count: 4,
			Reason: reasonReads + " (holdsContainers, 2); " + reasonCopies + " (constructMetadata, 2)",
		},
		{File: "modules/core/flagdef/same_definition.go", Count: 1, Reason: reasonReads + " (DeepEqual)"},
		{File: "notifier/describe.go", Count: 2, Reason: reasonCopies + " (withoutUpdatedBy)"},
	}
}

// metadataScopes are the directories of product code that can hold an answer or hand it on, with the reason; every
// other directory (tests, tools, benchmarks' helpers, documentation) is out of scope. The files of the repository root
// are in scope too (the library).
func metadataScopes() []string {
	return []string{
		"internal/", // the relay (handlers, flag runtime, flag sources, events, notification, cache), flag states
		"modules/",  // the core: evaluation, flag definitions, models, DTO
		"exporter/", // the data exporters read the events of the answers
		"notifier/", // the notifiers describe the flags and their changes
		"cmd/",      // the relay proxy and the CLIs
		"pkgs/",     // the shared packages
		"retriever/",
	}
}

func inMetadataScope(rel string) bool {
	if !strings.Contains(rel, "/") && rel != "" {
		return true
	}

	for _, dir := range metadataScopes() {
		if strings.HasPrefix(rel, dir) {
			return true
		}
	}

	return false
}

// TestMetadataWrites_Repository fails when code that evaluates flags or serves answers writes into the metadata map of
// an answer outside the list: the map is shared by every answer of the flag.
func TestMetadataWrites_Repository(t *testing.T) {
	t.Parallel()

	list := metadataWriteAllowList()
	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.File)
	}

	lines := map[string][]string{}
	found := map[string]int{}

	for file, count := range scanCalls(t, "../..", func(t *testing.T, path string, src any) int {
		t.Helper()

		writes := metadataWritesIn(t, path, src)

		rel := strings.TrimPrefix(filepath.ToSlash(path), "../../")
		for _, w := range writes {
			lines[rel] = append(lines[rel], fmt.Sprintf("%s:%d (%s)", rel, w.line, w.kind))
		}

		return len(writes)
	}) {
		if inMetadataScope(file) {
			found[file] = count
		}
	}

	for _, problem := range readAllProblems("a write into an answer's metadata", found, list) {
		file, _, _ := strings.Cut(problem, " ")
		assert.Fail(t, strings.Replace(problem, "read through pkgs/boundedio, or list it with a reason",
			"copy the map first (flagstate.CopyMetadata), or list it with a reason", 1),
			"the writes are at: %s", strings.Join(lines[file], ", "))
	}
}

const (
	withMaps      = "package p\nimport \"maps\"\n"
	withFlagstate = "package p\nimport \"" + flagstatePath + "\"\n"
	withFlagdef   = "package p\nimport \"" + flagdefPath + "\"\n"
)

func TestMetadataWriteCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want int
	}{
		{
			name: "index assignment on a Metadata field",
			src:  "package p\nfunc f(r R) { r.Metadata[\"k\"] = 1 }", want: 1,
		},
		{name: "delete on a Metadata field", src: "package p\nfunc f(r R) { delete(r.Metadata, \"k\") }", want: 1},
		{name: "a variable named metadata", src: "package p\nfunc f(metadata M) { metadata[\"k\"] = 1 }", want: 1},
		{
			name: "an alias of a Metadata field",
			src:  "package p\nfunc f(r R) { m := r.Metadata\n m[\"k\"] = 1\n delete(m, \"j\") }", want: 2,
		},
		{
			name: "an alias of GetMetadata",
			src:  "package p\nfunc f(r R) { m := r.GetMetadata()\n m[\"k\"] += 1 }", want: 1,
		},
		{name: "in a closure", src: "package p\n" +
			"func f(r R) { g := func() { r.Metadata[\"k\"] = 1 }\n g() }", want: 1},
		{name: "a read", src: "package p\n" +
			"func f(r R) { _ = r.Metadata[\"k\"]; n := len(r.Metadata); _ = n }", want: 0},
		{name: "another map", src: "package p\nfunc f(m M) { m[\"k\"] = 1; delete(m, \"j\") }", want: 0},
		// the allowed copy-writers: the copy is the writer's own
		{
			name: "a copy made by CopyMetadata",
			src:  withFlagstate + "func f(r R) { m := flagstate.CopyMetadata(r.Metadata, 1)\n m[\"k\"] = 1 }", want: 0,
		},
		{
			name: "a copy made by maps.Clone",
			src:  withMaps + "func f(r R) { m := maps.Clone(r.Metadata)\n m[\"k\"] = 1\n delete(m, \"j\") }", want: 0,
		},
		{
			name: "a copy made by CloneMetadata",
			src:  withFlagdef + "func f(r R) { m := flagdef.CloneMetadata(r.GetMetadata())\n clear(m) }", want: 0,
		},
		{
			name: "a read-only call",
			src:  withMaps + "func f(r R) { n := len(r.Metadata)\n _ = maps.Keys(r.Metadata) }", want: 0,
		},
		{
			name: "the map as a source of a copy",
			src:  withMaps + "func f(r R, x M) { maps.Copy(x, r.Metadata) }", want: 0,
		},
		// the shapes that review 402 found to pass, and the others of the same kind
		{name: "maps.Copy into the map", src: withMaps + "func f(r R, x M) { maps.Copy(r.Metadata, x) }", want: 1},
		{name: "maps.Insert into the map", src: withMaps + "func f(r R, x M) { maps.Insert(r.Metadata, x) }", want: 1},
		{name: "maps.DeleteFunc on the map", src: withMaps + "func f(r R) { maps.DeleteFunc(r.Metadata, g) }", want: 1},
		{name: "clear of the map", src: "package p\nfunc f(r R) { clear(r.Metadata) }", want: 1},
		{name: "a write through the getter", src: "package p\nfunc f(r R) { r.GetMetadata()[\"k\"] = 1 }", want: 1},
		{name: "an increment through the getter", src: "package p\n" +
			"func f(r R) { r.GetMetadata()[\"k\"]++ }", want: 1},
		{
			name: "a hand-off to a function whose parameter has another name",
			src:  "package p\nfunc f(r R) { g(r.Metadata) }\nfunc g(meta M) { meta[\"k\"] = 1 }", want: 1,
		},
		{name: "a hand-off of the getter", src: "package p\nfunc f(r R) { g(r.GetMetadata()) }", want: 1},
		{name: "a write through a pointer", src: "package p\nfunc f(r R) { (*r.Metadata)[\"k\"] = 1 }", want: 1},
		{name: "a delete through a pointer", src: "package p\nfunc f(r R) { delete(*r.Metadata, \"k\") }", want: 1},
		{
			name: "a write through a pointer alias",
			src:  "package p\nfunc f(r R) { m := *r.Metadata\n m[\"k\"] = 1 }", want: 1,
		},
		{
			name: "an alias of an alias",
			src:  "package p\nfunc f(r R) { m := r.Metadata\n n := m\n n[\"k\"] = 1 }", want: 1,
		},
		{
			name: "an alias of an alias written before its source in the text",
			src: "package p\nfunc f(r R) { var n M\n for { n = early\n late = r.Metadata\n early = late\n" +
				" n[\"k\"] = 1 } }",
			want: 1,
		},
		{
			name: "a reverse-order chain of five aliases in a loop",
			src: "package p\nfunc f(r R) { for range 5 {\n" + aliasChain(5) +
				" if v0 != nil { v0[\"k\"] = 1 } } }",
			want: 1,
		},
		{
			name: "a reverse-order chain of nine aliases",
			src:  "package p\nfunc f(r R) {\n" + aliasChain(9) + " v0[\"k\"] = 1 }", want: 1,
		},
		{
			name: "a local function named like the encoder",
			src:  "package p\nfunc f(r R) { Any(r.Metadata) }\nfunc Any(m M) { m[\"k\"] = 1 }", want: 1,
		},
		{
			name: "a local method named like the encoder on another receiver",
			src:  "package p\nfunc f(r R, x X) { x.Any(r.Metadata) }", want: 1,
		},
		{
			name: "a local function named like a copy helper",
			src: "package p\n" +
				"func f(r R) { CopyMetadata(r.Metadata) }\nfunc CopyMetadata(m M) { m[\"k\"] = 1 }", want: 1,
		},
		{
			name: "the package qualifier is a local variable named like an exempt package",
			src:  "package p\nfunc f(r R, maps X) { maps.Clone(r.Metadata) }", want: 1,
		},
		{
			name: "an aliased import of an exempt package is refused",
			src:  "package p\nimport other \"maps\"\nfunc f(r R) { m := other.Clone(r.Metadata)\n _ = m }", want: 1,
		},
		{
			name: "the encoder made by flagstate.NewObjectWriter",
			src: withFlagstate + "" +
				"func f(r R) { w := flagstate.NewObjectWriter(e)\n w.Any(r.Metadata) }",
			want: 0,
		},
		{
			name: "the encoder received as a parameter",
			src: withFlagstate + "" +
				"func f(r R, w *flagstate.ObjectWriter) { w.Any(r.Metadata) }",
			want: 0,
		},
		{
			name: "an aliased import of the encoder's package is refused",
			src: "package p\nimport fs \"github.com/blackbirdworks/semaphore/internal/flagstate\"\n" +
				"func f(r R) { w := fs.NewObjectWriter(e)\n w.Any(r.Metadata) }",
			want: 1,
		},
		{
			name: "a visitor that writes the metadata of the state it receives",
			src:  "package p\nfunc (c *C) Visit(key string, state *S) { state.Metadata[\"k\"] = 1 }", want: 1,
		},
		{
			name: "a visitor that deletes from the metadata of the state it receives",
			src:  "package p\nfunc (c *C) Visit(key string, state *S) { delete(state.Metadata, \"k\") }", want: 1,
		},
		{
			name: "a visitor that only keeps the metadata of the state",
			src:  "package p\nfunc (c *C) Visit(key string, state *S) { c.kept[key] = state.Metadata }", want: 0,
		},
		{name: "a var declaration", src: "package p\nfunc f(r R) { var m = r.Metadata\n m[\"k\"] = 1 }", want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, metadataWriteCount(t, fileA, tt.src))
		})
	}
}

// aliasChain is the source of a chain of variables written in reverse order: v0 = v1, v1 = v2, and so on, the last
// one is r.Metadata.
func aliasChain(length int) string {
	var out strings.Builder

	for i := range length {
		fmt.Fprintf(&out, " v%d = v%d\n", i, i+1)
	}

	fmt.Fprintf(&out, " v%d = r.Metadata\n", length)

	return out.String()
}

// A finding names the line of the write, so that the failure of the repository scan can name it.
func TestMetadataWritesIn_NamesTheLine(t *testing.T) {
	t.Parallel()

	src := "package p\n\nfunc f(r R) {\n\t_ = len(r.Metadata)\n\tclear(r.Metadata)\n\tr.Metadata[\"k\"] = 1\n}\n"

	writes := metadataWritesIn(t, fileA, src)
	require.Len(t, writes, 2)
	assert.Equal(t, 5, writes[0].line)
	assert.Equal(t, 6, writes[1].line)
}
