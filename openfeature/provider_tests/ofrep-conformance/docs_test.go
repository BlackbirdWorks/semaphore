package ofrepconformance_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The compatibility page states how many scenarios and sequences each OFREP provider suite runs: the numbers are
// those of the files, so a scenario added to a file cannot leave the page behind.
func TestClientCompatibilityPageStatesTheCountsOfTheFiles(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "relay-proxy", "client-compatibility.md"))
	require.NoError(t, err)

	page := string(raw)
	scenarios := len(loadScenarios(t))
	sequences := len(loadSequences(t).Sequences)

	// the Go provider, the JavaScript server provider and the JavaScript web provider run every scenario
	assert.Equal(t, 3, strings.Count(page, fmt.Sprintf("all %d scenarios", scenarios)))
	// only the web provider has change detection, and it runs every sequence
	assert.Equal(t, 1, strings.Count(page, fmt.Sprintf("all %d sequences", sequences)))
}
