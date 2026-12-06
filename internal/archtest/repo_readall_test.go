package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readAllAllowed is a use of [io.ReadAll] that the check lets through: File calls it Count times, for the Reason. The
// check fails for more (a read with no limit) and for fewer (the list only shrinks).
type readAllAllowed struct {
	File   string
	Reason string
	Count  int
}

const (
	dirNodeModules = "node_modules"
	fileA          = "a.go"
	fileB          = "b.go"

	reasonTestContainer      = "a test helper reads the output of a command that it ran in its own test container"
	reasonUnboundedRetriever = "unbounded like GO Feature Flag's retriever (owner's decision)"
	reasonTestDouble         = "a test double reads the request or the answer of the test that runs it"
)

// readAllAllowList is every call of [io.ReadAll] in non-test code of the repository. A read of a stream that the
// program does not trust goes through pkgs/boundedio, which refuses what is above its limit.
func readAllAllowList() []readAllAllowed {
	return []readAllAllowed{
		{
			File:  "pkgs/boundedio/boundedio.go",
			Count: 3,
			Reason: "the bounded reader itself, behind io.LimitReader and " +
				"http.MaxBytesReader",
		},
		{File: "retriever/githubretriever/retriever.go", Count: 3, Reason: reasonUnboundedRetriever +
			" (two reads); the third reads a prefix of an error answer through io.LimitReader to put it in the error " +
			"text: a long answer is cut, not refused"},
		{File: "retriever/shared/http.go", Count: 1, Reason: reasonUnboundedRetriever},
		{File: "retriever/shared/file.go", Count: 1, Reason: reasonUnboundedRetriever},
		{File: "retriever/bitbucketretriever/retriever.go", Count: 1, Reason: reasonUnboundedRetriever},
		{File: "retriever/gcstorageretriever/retriever.go", Count: 1, Reason: reasonUnboundedRetriever},
		{File: "retriever/azblobstorageretriever/retriever.go", Count: 1, Reason: reasonUnboundedRetriever},
		{File: "modules/core/segment/segmenttest/docker.go", Count: 2, Reason: reasonTestContainer},
		{File: "testhelpers/gopherstack/s3.go", Count: 1, Reason: reasonTestDouble},
		{File: "testhelpers/httpsink/httpsink.go", Count: 1, Reason: reasonTestDouble},
		{File: "internal/loadtest/relay/target.go", Count: 2, Reason: "the load generator reads the answers of the " +
			"relay it measures; it is a tool, not part of the relay"},
	}
}

// readAllImports returns the names that the file gives to io and io/ioutil, and whether it dot-imports one of them.
func readAllImports(t *testing.T, file *ast.File) (map[string]bool, bool) {
	t.Helper()

	names := map[string]bool{}
	dotImport := false

	for _, spec := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
		require.NoError(t, unquoteErr)

		if importPath != "io" && importPath != "io/ioutil" {
			continue
		}

		name := filepath.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}

		if name == "." {
			dotImport = true // the references are then a bare ReadAll, counted next to the selectors

			continue
		}

		names[name] = true
	}

	return names, dotImport
}

// readAllCount counts the calls of [io.ReadAll] (and the deprecated [io/ioutil.ReadAll]) in the source of one file.
func readAllCount(t *testing.T, path string, src any) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	names, dotImport := readAllImports(t, file)

	count := 0
	selected := map[*ast.Ident]bool{} // the names after a dot: x.ReadAll is not a bare ReadAll

	ast.Inspect(file, func(node ast.Node) bool {
		// every reference counts once, called or taken as a value (a variable or an argument: the call is made elsewhere)
		switch expr := node.(type) {
		case *ast.SelectorExpr:
			selected[expr.Sel] = true

			if pkg, isIdent := expr.X.(*ast.Ident); isIdent && expr.Sel.Name == "ReadAll" && names[pkg.Name] {
				count++
			}
		case *ast.Ident:
			if dotImport && expr.Name == "ReadAll" && !selected[expr] {
				count++
			}
		}

		return true
	})

	return count
}

// scanCalls counts the calls that count finds in every non-test file of the repository, by file.
func scanCalls(t *testing.T, root string, count func(t *testing.T, path string, src any) int) map[string]int {
	t.Helper()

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
			skipped := (strings.HasPrefix(entry.Name(), ".") && rel != ".") || entry.Name() == dirNodeModules
			if skipped {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			if calls := count(t, path, nil); calls > 0 {
				found[rel] = calls
			}
		}

		return nil
	})
	require.NoError(t, err)

	return found
}

// readAllProblems compares what the scan found with the allow-list; call names the call the list is about.
func readAllProblems(call string, found map[string]int, list []readAllAllowed) []string {
	allowed := map[string]readAllAllowed{}

	for _, entry := range list {
		allowed[entry.File] = entry
	}

	var problems []string

	for file, count := range found {
		entry, ok := allowed[file]

		switch {
		case !ok:
			problems = append(problems, file+" calls "+call+" "+strconv.Itoa(count)+" times: read through "+
				"pkgs/boundedio, or list it with a reason")
		case entry.Count != count:
			problems = append(problems, file+" calls "+call+" "+strconv.Itoa(count)+" times, the list says "+
				strconv.Itoa(entry.Count)+": fix the list")
		}
	}

	for file := range allowed {
		if _, ok := found[file]; !ok {
			problems = append(problems, file+" no longer calls "+call+": remove the entry")
		}
	}

	slices.Sort(problems)

	return problems
}

// TestReadAll_Repository fails when non-test code reads a stream with [io.ReadAll] outside pkgs/boundedio: such a read
// has no limit, and each copy of a limit has its own way to tell that the stream is too large. A read that is safe
// without the package is in the allow-list with its reason.
func TestReadAll_Repository(t *testing.T) {
	t.Parallel()

	list := readAllAllowList()

	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.File)
	}

	for _, problem := range readAllProblems("io.ReadAll", scanCalls(t, "../..", readAllCount), list) {
		assert.Fail(t, problem)
	}
}

func TestReadAllCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want int
	}{
		{name: "io.ReadAll", src: "package p\nimport \"io\"\nfunc f(r io.Reader) { _, _ = io.ReadAll(r) }", want: 1},
		{name: "ioutil", src: "package p\nimport \"io/ioutil\"\nfunc f() { _, _ = ioutil.ReadAll(nil) }", want: 1},
		{
			name: "renamed import",
			src:  "package p\nimport stdio \"io\"\nfunc f() { _, _ = stdio.ReadAll(nil) }",
			want: 1,
		},
		{name: "twice", src: "package p\nimport \"io\"\nfunc f() { _, _ = io.ReadAll(nil); io.ReadAll(nil) }", want: 2},
		{name: "another ReadAll", src: "package p\nimport \"x/y\"\nfunc f() { _, _ = y.ReadAll(nil) }", want: 0},
		{
			name: "io without ReadAll",
			src:  "package p\nimport \"io\"\nfunc f(r io.Reader) { _ = io.NopCloser(r) }",
			want: 0,
		},
		{name: "method named ReadAll", src: "package p\nfunc f(v T) { v.ReadAll() }", want: 0},
		{name: "taken as a value", src: "package p\nimport \"io\"\nvar read = io.ReadAll", want: 1},
		{name: "passed as an argument", src: "package p\nimport \"io\"\nfunc f() { use(io.ReadAll) }", want: 1},
		{name: "io dot import", src: "package p\nimport . \"io\"\nfunc f(r Reader) { _, _ = ReadAll(r) }", want: 1},
		{
			name: "dot import twice",
			src:  "package p\nimport . \"io\"\nfunc f(r Reader) { _, _ = ReadAll(r); _, _ = ReadAll(r) }",
			want: 2,
		},
		{
			name: "ioutil dot import next to io.ReadAll twice",
			src: "package p\nimport \"io\"\nimport . \"io/ioutil\"\n" +
				"func f() { _, _ = io.ReadAll(nil); _, _ = io.ReadAll(nil); _, _ = TempDir(\"\", \"\") }",
			want: 2,
		},
		{
			name: "dot import with a method named ReadAll",
			src:  "package p\nimport . \"io\"\nfunc f(v T, r Reader) { v.ReadAll(); _, _ = ReadAll(r) }",
			want: 1,
		},
		{name: "dot import without a read", src: "package p\nimport . \"io\"\nvar _ Reader", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, readAllCount(t, "p.go", tt.src))
		})
	}
}

func TestReadAllProblems(t *testing.T) {
	t.Parallel()

	list := []readAllAllowed{{File: fileA, Count: 1, Reason: "r"}, {File: fileB, Count: 2, Reason: "r"}}

	tests := []struct {
		name  string
		found map[string]int
		want  []string
	}{
		{name: "as listed", found: map[string]int{fileA: 1, fileB: 2}},
		{
			name:  "unlisted file",
			found: map[string]int{fileA: 1, fileB: 2, "c.go": 1},
			want:  []string{"c.go calls io.ReadAll 1 times: read through pkgs/boundedio, or list it with a reason"},
		},
		{
			name:  "more than listed",
			found: map[string]int{fileA: 2, fileB: 2},
			want:  []string{"a.go calls io.ReadAll 2 times, the list says 1: fix the list"},
		},
		{
			name:  "fewer than listed",
			found: map[string]int{fileA: 1, fileB: 1},
			want:  []string{"b.go calls io.ReadAll 1 times, the list says 2: fix the list"},
		},
		{
			name:  "entry without a call",
			found: map[string]int{fileA: 1},
			want:  []string{"b.go no longer calls io.ReadAll: remove the entry"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, readAllProblems("io.ReadAll", tt.found, list))
		})
	}
}

// TestReadAllFile runs the count and the comparison together on the source of one file that the list allows once.
func TestReadAllFile(t *testing.T) {
	t.Parallel()

	list := []readAllAllowed{{File: fileA, Count: 1, Reason: "r"}}

	const (
		twoReads = "func f() { _, _ = io.ReadAll(nil); _, _ = io.ReadAll(nil) }"
		refused  = "a.go calls io.ReadAll 2 times, the list says 1: fix the list"
	)

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{name: "one read", src: "package p\nimport \"io\"\nfunc f() { _, _ = io.ReadAll(nil) }"},
		{name: "two reads", src: "package p\nimport \"io\"\n" + twoReads, want: []string{refused}},
		{
			name: "two reads and a dot import of ioutil",
			src:  "package p\nimport \"io\"\nimport . \"io/ioutil\"\nvar _ = TempDir\n" + twoReads,
			want: []string{refused},
		},
		{
			name: "one read and a dot import of ioutil",
			src:  "package p\nimport \"io\"\nimport . \"io/ioutil\"\nvar _ = TempDir\nfunc f() { _, _ = io.ReadAll(nil) }",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			found := map[string]int{}
			if n := readAllCount(t, fileA, tt.src); n > 0 {
				found[fileA] = n
			}

			assert.Equal(t, tt.want, readAllProblems("io.ReadAll", found, list))
		})
	}
}
