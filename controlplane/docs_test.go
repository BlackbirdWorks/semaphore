package controlplane_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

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
