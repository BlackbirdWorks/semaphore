package relaycore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	pgURIEnv = "PG_URI"
)

// A bad client section of an HTTP, AWS, PostgreSQL or cloud storage kind stops the start even when no flag source uses
// the connection. The error names the connection and the key, never a value.
func TestNew_ClientSectionOfTheHTTPAWSAndPostgreSQLKindsIsCheckedAtStart(t *testing.T) {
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
		{
			name:       "s3, a typed setting",
			connection: `{type: s3, bucket: b, region: us-east-1, client: {retryMaxAttempts: 5}}`,
			wantText:   "refused: use retry.maxAttempts",
		},
		{
			name:       "kinesis, an s3 key",
			connection: `{type: kinesis, stream: s, region: us-east-1, client: {useAccelerate: true}}`,
			wantText:   "refused: only an s3 connection has it",
		},
		{
			name: "sqs, a proxy of the transport",
			connection: `{type: sqs, queueUrl: "https://sqs.us-east-1.amazonaws.com/1/q", region: us-east-1, ` +
				`client: {http: {proxy: x}}}`,
			wantText: "client.http.proxy: invalid client setting: refused",
		},
		{
			name:       "dynamodb, a range",
			connection: `{type: dynamodb, region: us-east-1, client: {requestMinCompressSizeBytes: 99999999}}`,
			wantText:   "expected an integer from 0 to 10485760",
		},
		{
			name:       "googleStorage, a proxy",
			connection: `{type: googleStorage, bucket: b, endpoint: "http://127.0.0.1:1/storage/v1/", client: {proxy: x}}`,
			wantText:   "client.proxy: invalid client setting: refused",
		},
		{
			name: "azureBlobStorage, a range",
			connection: `{type: azureBlobStorage, accountName: a, container: c, endpoint: "http://127.0.0.1:1/a", ` +
				`client: {maxIdleConns: 5000}}`,
			wantText: "expected an integer from 0 to 1024",
		},
		{
			name:       "postgresql, a refused session parameter",
			connection: `{type: postgresql, uri: {fromEnv: ` + pgURIEnv + `}, client: {runtimeParams: {search_path: x}}}`,
			wantText:   "client.runtimeParams.search_path: invalid client setting: refused",
		},
		{
			name:       "postgresql, a host",
			connection: `{type: postgresql, uri: {fromEnv: ` + pgURIEnv + `}, client: {host: elsewhere}}`,
			wantText:   "client.host: invalid client setting: unknown key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{hookEnv: hookURL, pgURIEnv: pgURI()})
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

func pgURI() string {
	return "postgres://u:" + testsecret.Decode("cA==") + "@127.0.0.1:1/db"
}
