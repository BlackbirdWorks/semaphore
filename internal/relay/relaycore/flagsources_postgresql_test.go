package relaycore_test

import (
	"errors"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
)

// A postgresql connection that cannot be built (a URI the driver refuses) stops the start and names the connection, and
// not the URI.
func TestFlagSourcesPostgreSQL_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(
		map[string]string{
			hookEnv:  hookURL,
			"PG_URI": "postgres://user:" + testsecret.Decode("UExBTlRFRA==") + "@h:notaport/db",
		},
	)
	deps, _ := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  repo:\n    type: postgresql\n    uri: {fromEnv: PG_URI}\n" +
		"flags:\n  sources:\n    - {connection: repo, key: sets.json}\n"

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "postgresql store")
	assert.NotContains(t, err.Error(), "PLANTED")
}
