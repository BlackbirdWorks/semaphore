package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The metadata map of an evaluation answer is built once for its flag, when the flag is validated, and shared by every
// answer (modules/core/flagdef/outcome_metadata.go): it is READ-ONLY. Code that adds or deletes a key copies the map
// first (flagstate.CopyMetadata, flagdef.CloneMetadata) and writes into the copy.
//
// metadataWriteCount counts, in one file, the index assignments and the deletes on a map that is named as an answer's
// metadata: a selector named Metadata, an identifier named metadata, and a local variable that the function
// assigned from a selector named Metadata (or a call of GetMetadata) before.
func metadataWriteCount(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	count := 0

	for _, decl := range file.Decls {
		fn, isFunc := decl.(*ast.FuncDecl)
		if !isFunc || fn.Body == nil {
			continue
		}

		count += writesInFunction(fn)
	}

	return count
}

const (
	metadataName       = "Metadata"
	metadataGetterName = "GetMetadata"
	metadataLocalName  = "metadata"
	deleteBuiltin      = "delete"
)

// writesInFunction counts the writes into a metadata map in one function (its closures included).
func writesInFunction(fn *ast.FuncDecl) int {
	aliases := map[string]bool{}
	count := 0

	ast.Inspect(fn.Body, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.AssignStmt:
			count += assignWrites(typed, aliases)
		case *ast.IncDecStmt:
			if isMetadataIndex(typed.X, aliases) {
				count++
			}
		case *ast.CallExpr:
			if isMetadataDelete(typed, aliases) {
				count++
			}
		}

		return true
	})

	return count
}

// isMetadataName tells whether the expression names the metadata map of an answer.
func isMetadataName(expr ast.Expr, aliases map[string]bool) bool {
	switch typed := expr.(type) {
	case *ast.SelectorExpr:
		return typed.Sel.Name == metadataName
	case *ast.Ident:
		return typed.Name == metadataLocalName || aliases[typed.Name]
	default:
		return false
	}
}

// isMetadataIndex tells whether the expression is an element of the metadata map of an answer.
func isMetadataIndex(expr ast.Expr, aliases map[string]bool) bool {
	index, ok := expr.(*ast.IndexExpr)

	return ok && isMetadataName(index.X, aliases)
}

// isMetadataDelete tells whether the call is a delete on the metadata map of an answer.
func isMetadataDelete(call *ast.CallExpr, aliases map[string]bool) bool {
	ident, ok := call.Fun.(*ast.Ident)

	return ok && ident.Name == deleteBuiltin && len(call.Args) > 0 && isMetadataName(call.Args[0], aliases)
}

// assignWrites counts the metadata elements an assignment sets, and remembers the variables that it makes an alias of
// the metadata map.
func assignWrites(assign *ast.AssignStmt, aliases map[string]bool) int {
	count := 0

	for i, left := range assign.Lhs {
		if isMetadataIndex(left, aliases) {
			count++
		}

		if ident, ok := left.(*ast.Ident); ok && i < len(assign.Rhs) && readsMetadata(assign.Rhs[i]) {
			aliases[ident.Name] = true
		}
	}

	return count
}

// readsMetadata tells whether the expression is the metadata map of an answer: a selector named Metadata, or a call of
// a method named GetMetadata.
func readsMetadata(expr ast.Expr) bool {
	switch typed := expr.(type) {
	case *ast.SelectorExpr:
		return typed.Sel.Name == metadataName
	case *ast.CallExpr:
		sel, ok := typed.Fun.(*ast.SelectorExpr)

		return ok && sel.Sel.Name == metadataGetterName
	default:
		return false
	}
}

const reasonFreshCopy = "writes into a copy that the function made itself (flagstate.CopyMetadata) for this answer"

// metadataWriteAllowList is every write into an answer's metadata map in the code that evaluates flags or hands the
// answers to a client, with the reason it is safe.
func metadataWriteAllowList() []readAllAllowed {
	return []readAllAllowed{
		{File: "internal/flagstate/flag_state.go", Count: 1, Reason: reasonFreshCopy + " (WithSegmentStatus)"},
		{File: "internal/relay/flagruntime/evaluator.go", Count: 3, Reason: reasonFreshCopy + " (ResponseMetadata)"},
		{File: "internal/relay/handler/ofrep/evaluate.go", Count: 2, Reason: reasonFreshCopy + " (singleMetadata)"},
		{
			File: "internal/relay/handler/ofrep/metadata.go", Count: 1,
			Reason: "documentMetadata deletes only from a map that its caller owns (own is set after a copy)",
		},
		{
			File: "modules/core/flagdef/metadata_constructor.go", Count: 1,
			Reason: "adds the rule name to the clone it just made (the fallback of a flag that was not validated)",
		},
	}
}

func inMetadataScope(rel string) bool {
	return !strings.Contains(rel, "/") && rel != "" ||
		strings.HasPrefix(rel, "internal/relay/") || strings.HasPrefix(rel, "internal/flagstate/") ||
		strings.HasPrefix(rel, "modules/core/")
}

// TestMetadataWrites_Repository fails when code that evaluates flags or serves answers writes into the metadata map of
// an answer outside the list: the map is shared by every answer of the flag.
func TestMetadataWrites_Repository(t *testing.T) {
	t.Parallel()

	list := metadataWriteAllowList()
	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.File)
	}

	found := map[string]int{}

	for file, count := range scanCalls(t, "../..", metadataWriteCount) {
		if inMetadataScope(file) {
			found[file] = count
		}
	}

	for _, problem := range readAllProblems("a write into an answer's metadata", found, list) {
		// the shared helper words its advice for io.ReadAll: this guard's advice is to copy first
		assert.Fail(t, strings.Replace(problem, "read through pkgs/boundedio, or list it with a reason",
			"copy the map first (flagstate.CopyMetadata), or list it with a reason", 1))
	}
}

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
		{name: "in a closure", src: "package p\nfunc f(r R) { g := func() { r.Metadata[\"k\"] = 1 }\n g() }", want: 1},
		{name: "a read", src: "package p\nfunc f(r R) { _ = r.Metadata[\"k\"]; n := len(r.Metadata); _ = n }", want: 0},
		{name: "another map", src: "package p\nfunc f(m M) { m[\"k\"] = 1; delete(m, \"j\") }", want: 0},
		{
			name: "a copy that is not an alias",
			src:  "package p\nfunc f(r R) { m := copyOf(r.Metadata)\n m[\"k\"] = 1 }", want: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, metadataWriteCount(t, fileA, tt.src))
		})
	}
}
