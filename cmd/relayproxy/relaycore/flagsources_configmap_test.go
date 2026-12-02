package relaycore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
)

// A kubernetesConfigMap connection that cannot be built (a token file with no endpoint is refused by the bootstrap
// file, an unusable CA bundle by the store) stops the start and names the connection.
func TestFlagSourcesConfigMap_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, _ := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  repo:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
		"    configMap: sets\n    endpoint: https://kube.example.com\n    tls: {caBundleFile: /etc/ca.pem}\n" +
		flagTail(httpSources("repo", "sets.yaml"), "")

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "tls.caBundleFile")
}
