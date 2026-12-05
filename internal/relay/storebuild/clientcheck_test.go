package storebuild_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
)

// CheckClients checks the client section of every kind with the code the clients are built with, and the error names
// the connection. A good section, and a connection with no section, pass.
func TestCheckClients(t *testing.T) {
	t.Parallel()

	const tail = "}\n"

	tests := []struct {
		name      string
		line      string
		wantError string
	}{
		{name: "no connection with a section", line: `type: file, path: /x` + tail},
		{name: "http", line: `type: http, url: "https://h.example", client: {maxIdleConns: 4}` + tail},
		{name: "http, bad", line: `type: http, url: "https://h.example", client: {proxy: x}` + tail, wantError: "client"},
		{name: "github, bad", line: `type: github, repositorySlug: a/b, client: {proxy: x}` + tail, wantError: "client"},
		{name: "gitlab, bad", line: `type: gitlab, repositorySlug: a/b, client: {proxy: x}` + tail, wantError: "client"},
		{name: "bitbucket, bad", line: `type: bitbucket, repositorySlug: a/b, client: {proxy: x}` + tail, wantError: "client"},
		{name: "s3", line: `type: s3, bucket: b, region: r, client: {useAccelerate: true}` + tail},
		{name: "s3, bad", line: `type: s3, bucket: b, region: r, client: {nope: 1}` + tail, wantError: "client"},
		{name: "kinesis, bad", line: `type: kinesis, stream: s, region: r, client: {nope: 1}` + tail, wantError: "client"},
		{name: "sqs, bad", line: `type: sqs, queueUrl: "https://q.example/1/q", region: r, client: {nope: 1}` + tail,
			wantError: "client"},
		{name: "dynamodb, bad", line: `type: dynamodb, region: r, client: {nope: 1}` + tail, wantError: "client"},
		{name: "googleStorage", line: `type: googleStorage, bucket: b, client: {maxIdleConns: 2}` + tail},
		{name: "googleStorage, bad", line: `type: googleStorage, bucket: b, client: {proxy: x}` + tail, wantError: "client"},
		{name: "azureBlobStorage, bad", line: `type: azureBlobStorage, accountName: a, container: c, client: {proxy: x}` + tail,
			wantError: "client"},
		{name: "postgresql", line: `type: postgresql, uri: {fromEnv: U}, client: {maxConns: 2}` + tail},
		{name: "postgresql, no section", line: `type: postgresql, uri: {fromEnv: U}` + tail},
		{name: "postgresql, bad", line: `type: postgresql, uri: {fromEnv: U}, client: {maxConns: 9999}` + tail,
			wantError: "client"},
		{name: "redis", line: `type: redis, addresses: ["h:1"], client: {minIdleConns: 2}` + tail},
		{name: "redis, bad", line: `type: redis, addresses: ["h:1"], client: {readOnly: true}` + tail, wantError: "client"},
		{name: "valkey", line: `type: valkey, addresses: ["h:1"], client: {maxFlushDelay: 20us}` + tail},
		{name: "valkey, bad", line: `type: valkey, addresses: ["h:1"], client: {disableCache: false}` + tail,
			wantError: "client"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n  v: {"+tt.line), nil, bootstrap.LoadOptions{})
			require.NoError(t, err)

			err = storebuild.CheckClients(cfg)
			if tt.wantError == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
			assert.ErrorContains(t, err, "connections.v.client")
		})
	}
}
