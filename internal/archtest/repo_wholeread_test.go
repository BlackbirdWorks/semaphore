package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wholeReadCalls returns the calls of an imported package that read a whole file or copy a whole stream with no limit:
// [os.ReadFile], [io/ioutil.ReadFile], [io/fs.ReadFile], [io.Copy] and [io.CopyBuffer]. [io.ReadAtLeast] reads into a
// buffer of the caller, so its size is bounded by that buffer and it is not watched. [io.ReadAll] has its own rule (see
// TestReadAll_Repository). A method named ReadFrom (the reader of a [bytes.Buffer]) is counted on any receiver.
func wholeReadCalls() map[string]map[string]bool {
	return map[string]map[string]bool{
		"os":        {readFileName: true},
		"io/ioutil": {readFileName: true},
		"io/fs":     {readFileName: true},
		"io":        {"Copy": true, "CopyBuffer": true},
	}
}

const (
	readFromMethod = "ReadFrom"
	readFileName   = "ReadFile"
)

// wholeReadCount counts the calls of [wholeReadCalls] and of the method ReadFrom in the source of one file.
func wholeReadCount(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	calls := wholeReadCalls()

	// the local name of each imported package that has watched calls
	names := map[string]map[string]bool{}

	for _, spec := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
		require.NoError(t, unquoteErr)

		watched, ok := calls[importPath]
		if !ok {
			continue
		}

		name := filepath.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}

		names[name] = watched
	}

	count := 0

	ast.Inspect(file, func(node ast.Node) bool {
		call, isCall := node.(*ast.CallExpr)
		if !isCall {
			return true
		}

		sel, isSel := call.Fun.(*ast.SelectorExpr)
		if !isSel {
			return true
		}

		if sel.Sel.Name == readFromMethod {
			count++

			return true
		}

		if pkg, isIdent := sel.X.(*ast.Ident); isIdent && names[pkg.Name][sel.Sel.Name] {
			count++
		}

		return true
	})

	return count
}

const (
	reasonOwnFile = "reads a file that the operator named for the program, or a fixture of the repository: the size of " +
		"a local file is the operator's own choice"
	reasonDiscard = "drains an answer into io.Discard: nothing is kept"
)

// wholeReadAllowList is every unbounded whole read of non-test code of the repository, with the reason it is safe, or
// the finding it is. A stream that the program does not trust goes through pkgs/boundedio.
func wholeReadAllowList() []readAllAllowed {
	return []readAllAllowed{
		{File: "openfeature/provider_tests/ofrep-conformance/validator.go", Count: 1, Reason: reasonOwnFile},
		{File: "testhelpers/fixture/check.go", Count: 1, Reason: reasonOwnFile},
		{File: "testhelpers/gcs_mock.go", Count: 1, Reason: reasonOwnFile},
		{File: "testhelpers/mock/mockretriever/file.go", Count: 1, Reason: reasonOwnFile},
		{File: "flagspec/flagfile/read_config_file.go", Count: 1, Reason: reasonOwnFile},
		{File: "rules/cmd/main.go", Count: 2, Reason: reasonOwnFile + " (a developer tool)"},
		{File: "retriever/httpretriever/retriever.go", Count: 1, Reason: "the CA bundle file the operator named"},
		{File: "retriever/githubretriever/retriever.go", Count: 1, Reason: "the private key file the operator named"},
		{
			File:  "internal/relay/flagsource/objectstore/configmapstore/access.go",
			Count: 3,
			Reason: "the service account token and CA bundle of the pod, and a file that the operator named (when the " +
				"ConfigMap source changes its file reads, change this count)",
		},
		{
			File: "internal/loadtest/relay/relay.go", Count: 1,
			Reason: reasonDiscard + " (the request body that the load test target receives)",
		},
		{File: "internal/loadtest/relay/target.go", Count: 3, Reason: reasonDiscard},
		{
			File: "exporter/gcstorageexporter/exporter.go", Count: 1,
			Reason: "uploads a temporary file that the exporter wrote: from a file to the writer of the object",
		},
	}
}

// TestWholeRead_Repository fails when non-test code reads a whole file or copies a whole stream without a limit,
// outside the list: [os.ReadFile], [io.Copy], and the method ReadFrom of a buffer, the other ways of what
// [io.ReadAll] does.
func TestWholeRead_Repository(t *testing.T) {
	t.Parallel()

	list := wholeReadAllowList()

	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.File)
	}

	for _, problem := range readAllProblems("a whole read", scanCalls(t, "../..", wholeReadCount), list) {
		assert.Fail(t, problem)
	}
}

func TestWholeReadCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want int
	}{
		{name: "os.ReadFile", src: "package p\nimport \"os\"\nfunc f() { _, _ = os.ReadFile(\"x\") }", want: 1},
		{
			name: "ioutil.ReadFile",
			src:  "package p\nimport \"io/ioutil\"\nfunc f() { _, _ = ioutil.ReadFile(\"x\") }",
			want: 1,
		},
		{name: "io.Copy", src: "package p\nimport \"io\"\nfunc f() { _, _ = io.Copy(nil, nil) }", want: 1},
		{
			name: "io.CopyBuffer",
			src:  "package p\nimport \"io\"\nfunc f() { _, _ = io.CopyBuffer(nil, nil, nil) }",
			want: 1,
		},
		{
			name: "fs.ReadFile",
			src:  "package p\nimport \"io/fs\"\nfunc f(d fs.FS) { _, _ = fs.ReadFile(d, \"x\") }", want: 1,
		},
		{name: "an aliased import", src: "package p\nimport o \"os\"\nfunc f() { _, _ = o.ReadFile(\"x\") }", want: 1},
		{name: "ReadFrom on a buffer", src: "package p\nfunc f(b B) { _, _ = b.ReadFrom(nil) }", want: 1},
		{
			name: "io.CopyN is bounded",
			src:  "package p\nimport \"io\"\nfunc f() { _, _ = io.CopyN(nil, nil, 1) }",
			want: 0,
		},
		{
			name: "os.Open is no whole read",
			src:  "package p\nimport \"os\"\nfunc f() { _, _ = os.Open(\"x\") }",
			want: 0,
		},
		{name: "a method named ReadFile", src: "package p\nfunc f(d D) { _, _ = d.ReadFile(\"x\") }", want: 0},
		{name: "another Copy", src: "package p\nimport \"x/y\"\nfunc f() { y.Copy(nil, nil) }", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, wholeReadCount(t, "p.go", tt.src))
		})
	}
}
