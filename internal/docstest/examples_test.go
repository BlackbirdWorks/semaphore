package docstest_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// loadOptions resolves every secret reference to a value, so that a documented file is checked for its shape.
func loadOptions() bootstrap.LoadOptions {
	return bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			// the settings variables of the relay stay unset; the secrets of the examples get a value
			if strings.HasPrefix(name, "SEMAPHORE_") {
				return "", false
			}

			return "x", true
		},
		ReadFile:           func(string) ([]byte, error) { return []byte("x"), nil },
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
}

// Every bootstrap file of the documentation loads with the validation of the relay: a fenced yaml block that starts
// with `version: 2`, and a here-document of a shell block that does.
func TestDocumentedBootstrapFilesLoad(t *testing.T) {
	t.Parallel()

	found := 0

	for _, page := range pages(t) {
		for _, block := range fences(t, page) {
			var files []string

			switch block.lang {
			case langYAML, "yml":
				files = []string{block.body}
			case langShell, "bash", "sh":
				files = heredocs(block.body, "YAML")
			}

			for _, file := range files {
				if !strings.HasPrefix(strings.TrimSpace(stripComments(file)), "version: 2") {
					continue
				}

				found++

				t.Run(block.name(), func(t *testing.T) {
					t.Parallel()

					_, err := bootstrap.Parse([]byte(file), nil, loadOptions())
					require.NoError(t, err)
				})
			}
		}
	}

	assert.Greater(t, found, 20, "the pages show bootstrap files")
}

// stripComments drops the comment lines at the head of a block.
func stripComments(text string) string {
	for {
		trimmed := strings.TrimSpace(text)
		if !strings.HasPrefix(trimmed, "#") {
			return trimmed
		}

		_, after, _ := strings.Cut(trimmed, "\n")
		text = after
	}
}

// Every fenced block of the getting-started page is marked: a shell block is run, a text block is the output of the
// block before it, and no block of another language is left unchecked.
func TestGettingStartedBlocksAreMarked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lang       string
		wantMarker string
	}{
		{lang: langShell, wantMarker: markerRun},
		{lang: "text", wantMarker: markerOutput},
	}

	pagesToCheck := []string{gettingPage, gettingFilePage, guideGettingPage, guideGettingFilePage}
	blocks := make([]fence, 0, 2*len(pagesToCheck))

	for _, page := range pagesToCheck {
		blocks = append(blocks, fences(t, page)...)
	}

	require.NotEmpty(t, blocks)

	seen := map[string]int{}

	for _, block := range blocks {
		seen[block.lang]++

		var want string

		for _, tt := range tests {
			if tt.lang == block.lang {
				want = tt.wantMarker
			}
		}

		assert.Equal(t, want, block.marker, "block %s (%s)", block.name(), block.lang)
	}

	assert.Len(t, seen, len(tests), "the page has only the languages of the table: %v", seen)
}

// The emulator image of the page is the one the tests of the repository run.
func TestGettingStartedUsesThePinnedEmulator(t *testing.T) {
	t.Parallel()

	for _, path := range []string{gettingPage, guideGettingPage} {
		page, err := os.ReadFile(path)
		require.NoError(t, err)

		assert.Contains(t, string(page), gopherstack.Image, path)
	}
}
