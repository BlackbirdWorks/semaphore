package flagspec_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/testhelpers/apisurface"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const decodeError = "DecodeError"

const docsPage = "../docs/userguide/go-module/flagspec.md"

// TestPublicAPISnapshot pins the exported Go API of the flagspec packages. The declarations (signatures,
// types, exported fields, constants with their values; no bodies or comments) of every non-test file of the build
// for linux/amd64 are printed in a stable order and compared with testdata/fixtures/api.txt. A type of another
// package is printed with its import path ("net/http".Request), not the alias of the file.
//
// A line that disappears or changes is a breaking change of a package with a semver promise: it needs a new major
// path, not an edit of the fixture. A line that is only added is compatible: run `task flagspec-api-update`
// (UPDATE_FIXTURES=1) and commit the file with the change.
func TestPublicAPISnapshot(t *testing.T) {
	t.Parallel()

	var out strings.Builder

	for _, dir := range []string{".", "flagcheck"} {
		_, _ = out.WriteString("## " + filepath.ToSlash(filepath.Join("flagspec", dir)) + "\n")

		for _, decl := range apisurface.Declarations(t, dir) {
			_, _ = out.WriteString(decl + "\n")
		}

		_, _ = out.WriteString("\n")
	}

	fixture.Assert(t, fixturesFS, "api.txt", out.String())
}

// TestStructTagSnapshot pins every exported field and its tags: a change of the wire format fails here.
// Update testdata/fixtures/tags.txt (UPDATE_FIXTURES=1) only for an additive change of a new version.
func TestStructTagSnapshot(t *testing.T) {
	t.Parallel()

	types := []reflect.Type{
		reflect.TypeFor[flagspec.Document](),
		reflect.TypeFor[flagspec.Object](),
		reflect.TypeFor[flagspec.Checksum](),
		reflect.TypeFor[flagspec.FlagSetFile](),
		reflect.TypeFor[flagspec.FlagSet](),
		reflect.TypeFor[flagspec.Flag](),
		reflect.TypeFor[flagspec.Rule](),
		reflect.TypeFor[flagspec.ProgressiveRollout](),
		reflect.TypeFor[flagspec.ProgressiveRolloutStep](),
		reflect.TypeFor[flagspec.ScheduledStep](),
		reflect.TypeFor[flagspec.Experimentation](),
		reflect.TypeFor[flagspec.SpanAttributes](),
		reflect.TypeFor[flagspec.SegmentsDocument](),
		reflect.TypeFor[flagspec.SegmentDefinition](),
		reflect.TypeFor[flagspec.SegmentVersion](),
		reflect.TypeFor[flagspec.LRUSettings](),
		reflect.TypeFor[flagspec.SegmentLRU](),
		reflect.TypeFor[flagspec.BreakerSettings](),
	}

	names := make([]string, 0, len(types))
	for _, typ := range types {
		names = append(names, typ.Name())
	}

	// a new exported struct cannot be forgotten: it is pinned here, or named in notConfiguration with its reason
	files := productionFiles(t)
	declared := make([]string, 0, len(files))

	for _, file := range files {
		declared = append(declared, exportedStructs(t, file, nil)...)
	}

	assert.Empty(t, unlisted(declared, names, notConfiguration()),
		"every exported struct is pinned here or named in notConfiguration")
	assert.Empty(t, unlisted(notConfiguration(), nil, declared),
		"notConfiguration names a struct that does not exist any more")

	var out strings.Builder

	for _, typ := range types {
		for field := range typ.Fields() {
			fmt.Fprintf(&out, "%s.%s %s json=%q yaml=%q\n", typ.Name(), field.Name, field.Type,
				field.Tag.Get("json"), field.Tag.Get("yaml"))
		}
	}

	fixture.Assert(t, fixturesFS, "tags.txt", out.String())
}

// notConfiguration are the exported structs of the package that no file is decoded from: the errors and the results
// of the checks. Every other exported struct is a type of the wire (yaml decodes a field with no tag by its lowercased
// name, so a struct with no tags or one that only embeds a tagged struct is a contract too) and is pinned in
// TestStructTagSnapshot.
func notConfiguration() []string {
	return []string{
		decodeError, "UnsupportedVersionError", "KindError", // the errors of decoding
		"FieldError", "ValidationError", "LRUProblem", "BreakerProblem", // the errors of validation
		"FlagsTree", "FlagEntry", "FlagCheck", // the result of the check of a tree of flag files
		"DecodeInfo",               // what a decode reports besides the document
		"UTCTime", "TOMLDateError", // the date type: it reads its text, and the error of a TOML date
	}
}

// productionFiles returns the Go files of the package that are not tests.
func productionFiles(t *testing.T) []string {
	t.Helper()

	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	var files []string

	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() && strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go") {
			files = append(files, name)
		}
	}

	return files
}

// exportedStructs returns the names of the exported struct types of one source, tags or not.
func exportedStructs(t *testing.T, path string, src any) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, 0)
	require.NoError(t, err)

	var names []string

	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}

		for _, spec := range gen.Specs {
			typeSpec, isType := spec.(*ast.TypeSpec)
			if !isType || !typeSpec.Name.IsExported() {
				continue
			}

			if _, isStruct := typeSpec.Type.(*ast.StructType); isStruct {
				names = append(names, typeSpec.Name.Name)
			}
		}
	}

	return names
}

// unlisted returns the names of declared that are in neither list.
func unlisted(declared, pinned, exempt []string) []string {
	var out []string

	for _, name := range declared {
		if !slices.Contains(pinned, name) && !slices.Contains(exempt, name) {
			out = append(out, name)
		}
	}

	return out
}

// TestExportedStructsAreAllFound is the self-test of the completeness rule of TestStructTagSnapshot: every form of
// exported struct is declared by the reader, and a declared one that is pinned or exempt is let through.
func TestExportedStructsAreAllFound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		src          string
		pinned       []string
		wantDeclared []string
		wantUnlisted []string
	}{
		{
			name: "a struct with tags", src: "package p\ntype A struct { X int `yaml:\"x\"` }",
			wantDeclared: []string{"A"}, wantUnlisted: []string{"A"},
		},
		{
			name: "a struct with no tags", src: "package p\ntype B struct { X int }",
			wantDeclared: []string{"B"}, wantUnlisted: []string{"B"},
		},
		{
			name: "a struct that only embeds a tagged struct", src: "package p\ntype C struct { A }",
			wantDeclared: []string{"C"}, wantUnlisted: []string{"C"},
		},
		{
			name: "a struct in a group of declarations", src: "package p\ntype (\nD struct{}\nE struct{ X int }\n)",
			wantDeclared: []string{"D", "E"}, wantUnlisted: []string{"D", "E"},
		},
		{
			name: "a pinned struct", src: "package p\ntype A struct{}", pinned: []string{"A"},
			wantDeclared: []string{"A"},
		},
		{
			name: "a struct of the exempt list", src: "package p\ntype " + decodeError + " struct{}",
			wantDeclared: []string{decodeError},
		},
		{name: "an unexported struct", src: "package p\ntype a struct{ X int }"},
		{name: "a type that is no struct", src: "package p\ntype N int\ntype I interface{}\ntype M map[string]int"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			declared := exportedStructs(t, "p.go", tt.src)
			assert.Equal(t, tt.wantDeclared, declared)
			assert.Equal(t, tt.wantUnlisted, unlisted(declared, tt.pinned, []string{decodeError}))
		})
	}
}

// TestDependencyClosure asserts that the production files import only the standard library, yaml.v3 and the date
// type of this module, which itself imports nothing else.
func TestDependencyClosure(t *testing.T) {
	t.Parallel()

	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps",
		"-f", `{{if not .Standard}}{{.ImportPath}}{{end}}`, ".").Output()
	require.NoError(t, err)

	got := strings.Fields(string(out))
	assert.ElementsMatch(t, []string{
		"github.com/blackbirdworks/semaphore/flagspec",
		"gopkg.in/yaml.v3",
	}, got)
}

// docFlags is the flag file of the example of the documentation page.
func docFlags() flagspec.Flags {
	return flagspec.Flags{"new-checkout": {
		Variations: map[string]any{"on": true, "off": false},
		Targeting: []flagspec.Rule{
			{Name: new("beta"), Query: new(queryBeta), Percentage: map[string]float64{"on": 100, "off": 0}},
		},
		DefaultRule: &flagspec.Rule{Variation: new(variationOff)},
	}}
}

// docBlock returns the code block that follows the marker comment <!-- flagspec-doc: name -->.
func docBlock(t *testing.T, page, name string) string {
	t.Helper()

	_, after, found := strings.Cut(page, "<!-- flagspec-doc: "+name+" -->\n")
	require.True(t, found, "marker %q is missing from the page", name)

	_, body, found := strings.Cut(after, "```yaml\n")
	require.True(t, found)

	block, _, found := strings.Cut(body, "```")
	require.True(t, found)

	return block
}

// TestDocsExamplesAreWhatTheCodeProduces: the YAML example of the flag file on the documentation page is read as
// the flag file it shows, and it validates.
func TestDocsExamplesAreWhatTheCodeProduces(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(docsPage)
	require.NoError(t, err)

	page := string(raw)

	flags, _, err := flagspec.UnmarshalFlags([]byte(docBlock(t, page, "flags")), flagspec.FormatYAML)
	require.NoError(t, err)
	assert.Equal(t, docFlags(), flags)
	require.NoError(t, flagspec.ValidateFlags(flags))
}

// TestSegmentsDocsExamples: the segments document of the format page is the one the tests build, and the YAML
// examples of the segment pages (marked <!-- segments-doc -->) decode and validate.
func TestSegmentsDocsExamples(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(docsPage)
	require.NoError(t, err)

	got, _, err := flagspec.UnmarshalSegments([]byte(docBlock(t, string(raw), "segments")))
	require.NoError(t, err)
	assert.Equal(t, wantSegmentsV1(), got)

	pages := []string{
		"../docs/userguide/reference/segments-static-formats.md", "../docs/userguide/reference/segments-store-setup.md",
		"../docs/userguide/reference/segments-choosing.md",
		"../docs/userguide/reference/segments-redis.md", "../docs/userguide/reference/segments-valkey.md",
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

			doc, info, decodeErr := flagspec.UnmarshalSegments([]byte(block))
			require.NoError(t, decodeErr, page)
			assert.Empty(t, info.UnknownFields)
			require.NoError(t, flagspec.ValidateSegments(doc), page)
		}
	}
}
