package bootstrap_test

import (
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

		require.NotPanics(t, func() {
			_, err = bootstrap.Parse([]byte(text), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, bootstrap.ErrSyntax)
	}
}
