package relaycore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
)

// A mongodb connection that cannot be built (a URI the driver refuses) stops the start and names the connection, and
// not the URI.
func TestFlagSourcesMongoDB_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL, "MONGO_URI": "http://user:PLANTED@h"})
	deps, _ := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  repo:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: MONGO_URI}\n" +
		"flags:\n  sources:\n    - {connection: repo, key: sets.json}\n"

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "mongodb store")
	assert.NotContains(t, err.Error(), "PLANTED")
}
