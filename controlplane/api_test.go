package controlplane_test

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// TestPublicAPISnapshot pins the exported Go API of the controlplane packages. The declarations (signatures,
// types, exported fields, constants; no bodies or comments) of every non-test file are printed in a stable order
// and compared with testdata/fixtures/api.txt. Methods of unexported types are left out and a type of another
// package is printed with its import path ("net/http".Request), not the alias of the file.
//
// A line that disappears or changes is a breaking change of a package with a semver promise: it needs a new major
// path, not an edit of the fixture. A line that is only added is compatible: run `task controlplane-api-update`
// (UPDATE_FIXTURES=1) and commit the file with the change.
func TestPublicAPISnapshot(t *testing.T) {
	t.Parallel()

	var out strings.Builder

	for _, dir := range []string{".", "flagcheck"} {
		out.WriteString("## " + filepath.ToSlash(filepath.Join("controlplane", dir)) + "\n")

		for _, decl := range exportedDeclarations(t, dir) {
			out.WriteString(decl + "\n")
		}

		out.WriteString("\n")
	}

	fixture.Assert(t, fixturesFS, "api.txt", out.String())
}

// exportedDeclarations returns the printed exported declarations of the production files of dir, sorted.
func exportedDeclarations(t *testing.T, dir string) []string {
	t.Helper()

	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	var decls []string

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, parseErr := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		require.NoError(t, parseErr)

		if !ast.FileExports(file) {
			continue
		}

		imports := importNames(file)

		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				if !receiverIsExported(fn) {
					continue
				}

				fn.Body = nil
			}

			qualify(decl, imports)

			var buf bytes.Buffer

			require.NoError(t, printer.Fprint(&buf, fset, decl))
			decls = append(decls, buf.String())
		}
	}

	slices.Sort(decls)

	return decls
}

// receiverIsExported is false for a method of an unexported type: it is not part of the API.
func receiverIsExported(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return true
	}

	expr := fn.Recv.List[0].Type

	for {
		switch typ := expr.(type) {
		case *ast.StarExpr:
			expr = typ.X
		case *ast.IndexExpr:
			expr = typ.X
		case *ast.IndexListExpr:
			expr = typ.X
		case *ast.Ident:
			return typ.IsExported()
		default:
			return true
		}
	}
}

// importNames maps the name a file uses for each import to the import path.
func importNames(file *ast.File) map[string]string {
	names := map[string]string{}

	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}

		var name string

		if spec.Name != nil {
			name = spec.Name.Name
		} else {
			name = path[strings.LastIndex(path, "/")+1:]
			name = strings.TrimSuffix(name, versionSuffix(name))
		}

		names[name] = path
	}

	return names
}

// versionSuffix returns the ".v3" of "yaml.v3", the only form of a version in a package name used here.
func versionSuffix(name string) string {
	idx := strings.LastIndex(name, ".v")
	if idx < 0 {
		return ""
	}

	return name[idx:]
}

// qualify rewrites every pkg.Name of a foreign type or value in decl to "import/path".Name, so that the snapshot
// names the package and not the alias a file happens to use.
func qualify(decl ast.Decl, imports map[string]string) {
	ast.Inspect(decl, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		if ident, isIdent := sel.X.(*ast.Ident); isIdent {
			if path, known := imports[ident.Name]; known {
				ident.Name = strconv.Quote(path)
			}
		}

		return true
	})
}

// TestStructTagSnapshot pins every exported field and its tags: a change of the wire format fails here.
// Update testdata/fixtures/tags.txt (UPDATE_FIXTURES=1) only for an additive change of a new version.
func TestStructTagSnapshot(t *testing.T) {
	t.Parallel()

	types := []reflect.Type{
		reflect.TypeFor[controlplane.Manifest](),
		reflect.TypeFor[controlplane.ManifestObject](),
		reflect.TypeFor[controlplane.Checksum](),
		reflect.TypeFor[controlplane.FlagSetDocument](),
		reflect.TypeFor[controlplane.FlagSet](),
		reflect.TypeFor[controlplane.Flag](),
		reflect.TypeFor[controlplane.Rule](),
		reflect.TypeFor[controlplane.ProgressiveRollout](),
		reflect.TypeFor[controlplane.ProgressiveRolloutStep](),
		reflect.TypeFor[controlplane.ScheduledStep](),
		reflect.TypeFor[controlplane.Experimentation](),
	}

	var out strings.Builder

	for _, typ := range types {
		for field := range typ.Fields() {
			fmt.Fprintf(&out, "%s.%s %s json=%q yaml=%q\n", typ.Name(), field.Name, field.Type,
				field.Tag.Get("json"), field.Tag.Get("yaml"))
		}
	}

	fixture.Assert(t, fixturesFS, "tags.txt", out.String())
}

// TestDependencyClosure asserts that the production files import only the standard library and yaml.v3.
func TestDependencyClosure(t *testing.T) {
	t.Parallel()

	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps",
		"-f", `{{if not .Standard}}{{.ImportPath}}{{end}}`, ".").Output()
	require.NoError(t, err)

	got := strings.Fields(string(out))
	assert.ElementsMatch(t, []string{
		"github.com/blackbirdworks/semaphore/controlplane",
		"gopkg.in/yaml.v3",
	}, got)
}

const docsPage = "../docs/go-module/controlplane.md"

// docFlags is the flag file of the example of the documentation page.
func docFlags() controlplane.Flags {
	return controlplane.Flags{"new-checkout": {
		Variations: map[string]any{"on": true, "off": false},
		Targeting: []controlplane.Rule{
			{Name: new("beta"), Query: new(queryBeta), Percentage: map[string]float64{"on": 100, "off": 0}},
		},
		DefaultRule: &controlplane.Rule{Variation: new(variationOff)},
	}}
}

// docBlock returns the code block that follows the marker comment <!-- controlplane-doc: name -->.
func docBlock(t *testing.T, page, name string) string {
	t.Helper()

	_, after, found := strings.Cut(page, "<!-- controlplane-doc: "+name+" -->\n")
	require.True(t, found, "marker %q is missing from the page", name)

	_, body, found := strings.Cut(after, "```yaml\n")
	require.True(t, found)

	block, _, found := strings.Cut(body, "```")
	require.True(t, found)

	return block
}

// TestDocsExamplesAreWhatTheCodeProduces: the YAML example of the flag file on the documentation page is exactly the
// output of the Marshal function and it validates.
func TestDocsExamplesAreWhatTheCodeProduces(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(docsPage)
	require.NoError(t, err)

	page := string(raw)

	flagsBody, err := controlplane.MarshalFlags(docFlags())
	require.NoError(t, err)

	assert.Equal(t, string(flagsBody), docBlock(t, page, "flags"))

	flags, _, err := controlplane.UnmarshalFlags([]byte(docBlock(t, page, "flags")), controlplane.FormatYAML)
	require.NoError(t, err)
	require.NoError(t, controlplane.ValidateFlags(flags))
}

// TestSegmentsDocsExamples: the segments document of the format page is what MarshalSegments writes, and the YAML
// examples of the segment pages (marked <!-- segments-doc -->) decode and validate.
func TestSegmentsDocsExamples(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(docsPage)
	require.NoError(t, err)

	want, err := controlplane.MarshalSegments(wantSegmentsV1())
	require.NoError(t, err)
	assert.Equal(t, string(want), docBlock(t, string(raw), "segments"))

	pages := []string{
		"../docs/configure-flags/segments-static.md", "../docs/configure-flags/segments-dynamic.md",
		"../docs/configure-flags/segments-choosing.md",
		"../docs/configure-flags/segments-redis.md", "../docs/configure-flags/segments-valkey.md",
	}

	for _, page := range pages {
		data, readErr := os.ReadFile(page)
		require.NoError(t, readErr)

		examples := strings.Count(string(data), "<!-- segments-doc -->")
		require.Positive(t, examples, page)

		rest := string(data)

		for range examples {
			_, after, _ := strings.Cut(rest, "<!-- segments-doc -->\n")
			rest = after

			_, body, found := strings.Cut(after, "```yaml\n")
			require.True(t, found)

			block, _, _ := strings.Cut(body, "```")

			doc, info, decodeErr := controlplane.UnmarshalSegments([]byte(block))
			require.NoError(t, decodeErr, page)
			assert.Empty(t, info.UnknownFields)
			require.NoError(t, controlplane.ValidateSegments(doc), page)
		}
	}
}

// TestDocsExampleIsTheExampleTest: the code block of the page is the source of the Example test of the package, so the
// sample compiles, runs and keeps its output.
func TestDocsExampleIsTheExampleTest(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(docsPage)
	require.NoError(t, err)

	source, err := os.ReadFile("example_test.go")
	require.NoError(t, err)

	_, after, found := strings.Cut(string(source), "// A flag file written by a Go program")
	require.True(t, found)

	body, _, found := strings.Cut(after, "\n}\n")
	require.True(t, found)

	want := "// A flag file written by a Go program" + body + "\n}\n"

	_, block, found := strings.Cut(string(raw), "<!-- controlplane-doc: example -->\n```go\n")
	require.True(t, found, "the page marks the example block")

	got, _, found := strings.Cut(block, "```")
	require.True(t, found)

	assert.Equal(t, want, got)
	assert.Contains(t, want, "// Output:", "the sample is checked by its output")
}
