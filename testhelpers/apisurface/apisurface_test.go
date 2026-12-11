package apisurface_test

import (
	"embed"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/testhelpers/apisurface"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// TestDeclarations: exported declarations only, no bodies, methods of unexported types and test files left out, a type
// of another package named by its import path (not the alias of the file), in sorted order.
func TestDeclarations(t *testing.T) {
	t.Parallel()

	got := strings.Join(apisurface.Declarations(t, "testdata/sample"), "\n") + "\n"

	fixture.Assert(t, fixturesFS, "sample.txt", got)
	assert.NotContains(t, got, "hidden")
	assert.NotContains(t, got, "Skipped")
}
