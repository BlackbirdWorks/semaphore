package bootstrap_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// A merge key whose mapping holds a key that is not hashable makes the YAML library panic: the bootstrap file is read
// again while the relay runs, and the panic is a syntax error of the file instead.
func TestParse_YAMLLibraryPanicIsAnError(t *testing.T) {
	t.Parallel()

	for _, text := range []string{
		"version: 2\nconnections: {<<,000,{}}\n",
	} {
		var err error

		require.NotPanics(t, func() { _, err = bootstrap.Parse([]byte(text), nil, bootstrap.LoadOptions{}) })
		require.Error(t, err)
		assert.ErrorIs(t, err, bootstrap.ErrSyntax)
	}
}

func TestParse_DeepAliasDAGIsAnError(t *testing.T) {
	t.Parallel()

	var doc strings.Builder

	_, _ = doc.WriteString("version: 2\nevaluation:\n  contextEnrichment:\n    a0: &a0 {x: 1, y: 2}\n")

	for i := 1; i <= 25; i++ {
		fmt.Fprintf(&doc, "    a%d: &a%d {x: *a%d, y: *a%d}\n", i, i, i-1, i-1)
	}

	_, err := bootstrap.Parse([]byte(doc.String()), nil, bootstrap.LoadOptions{})
	require.ErrorIs(t, err, bootstrap.ErrSyntax)
	assert.Contains(t, err.Error(), "complexity limit")
}
