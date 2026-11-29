package manifestreader_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
)

// TestDocsListEveryCaseOfTheReaderSuite: the cases listed under "Writing a reader" in the docs page are the cases of
// the suite. A case added to the suite fails this test until the page lists it.
func TestDocsListEveryCaseOfTheReaderSuite(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "concepts", "control-plane-file-store.md"))
	require.NoError(t, err)

	item := regexp.MustCompile("(?m)^- `([a-z0-9-]+)`: ")

	_, section, found := strings.Cut(string(page), "\n## Writing a reader\n")
	require.True(t, found, "the page has a Writing a reader section")

	matches := item.FindAllStringSubmatch(section, -1)
	names := make([]string, 0, len(matches))

	for _, match := range matches {
		names = append(names, match[1])
	}

	slices.Sort(names)

	assert.Equal(t, readertest.CaseNames(), names, "the cases of the docs list and of the reader suite")
}
