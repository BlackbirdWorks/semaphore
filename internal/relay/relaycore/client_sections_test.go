package relaycore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
)

// A bad client section of an HTTP kind stops the start even when no flag source uses the connection. The error names
// the connection and the key, never a value.
func TestNew_ClientSectionOfTheHTTPKindsIsCheckedAtStart(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		connection string
		wantText   string
	}{
		{
			name:       "http, a proxy",
			connection: `{type: http, url: "https://flags.example.com", client: {proxy: "http://p.example"}}`,
			wantText:   "client.proxy: invalid client setting: refused",
		},
		{
			name:       "github, a typed setting",
			connection: `{type: github, repositorySlug: a/b, client: {tlsHandshakeTimeout: 1s}}`,
			wantText:   "refused: use timeouts.connect",
		},
		{
			name:       "gitlab, a range",
			connection: `{type: gitlab, repositorySlug: a/b, client: {maxConnsPerHost: 5000}}`,
			wantText:   "expected an integer from 0 to 1024",
		},
		{
			name:       "bitbucket, an unknown key",
			connection: `{type: bitbucket, repositorySlug: a/b, client: {maxIdleConn: 1}}`,
			wantText:   "unknown key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{hookEnv: hookURL})
			deps, _ := newDeps(t, opts)

			doc := "version: 2\nconnections:\n  other: " + tt.connection + "\n  other2: {type: file, path: /tmp}\n" +
				flagTail("    - {connection: other2, prefix: flagsets/}\n", "")

			_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.Error(t, err)

			buildErr, ok := errors.AsType[*relaycore.BuildError](err)
			require.True(t, ok)
			assert.Equal(t, "connections.other", buildErr.Path)
			assert.Contains(t, err.Error(), tt.wantText)
		})
	}
}
