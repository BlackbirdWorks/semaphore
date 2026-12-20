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

	const wantPath = "connections.v.client"

	tests := []struct {
		name string
		line string
		bad  bool
	}{
		{name: "no connection with a section", line: `type: file, path: /x`},
		{name: "http", line: `type: http, url: "https://h.example", client: {maxIdleConns: 4}`},
		{name: "http, bad", line: `type: http, url: "https://h.example", client: {proxy: x}`, bad: true},
		{name: "github, bad", line: `type: github, repositorySlug: a/b, client: {proxy: x}`, bad: true},
		{name: "gitlab, bad", line: `type: gitlab, repositorySlug: a/b, client: {proxy: x}`, bad: true},
		{name: "bitbucket, bad", line: `type: bitbucket, repositorySlug: a/b, client: {proxy: x}`, bad: true},
		{name: "s3", line: `type: s3, bucket: b, region: r, client: {useAccelerate: true}`},
		{name: "s3, bad", line: `type: s3, bucket: b, region: r, client: {nope: 1}`, bad: true},
		{name: "kinesis, bad", line: `type: kinesis, stream: s, region: r, client: {nope: 1}`, bad: true},
		{
			name: "sqs, bad", bad: true,
			line: `type: sqs, queueUrl: "https://q.example/1/q", region: r, client: {nope: 1}`,
		},
		{name: "dynamodb, bad", line: `type: dynamodb, region: r, client: {nope: 1}`, bad: true},
		{name: "googleStorage", line: `type: googleStorage, bucket: b, client: {maxIdleConns: 2}`},
		{name: "googleStorage, bad", line: `type: googleStorage, bucket: b, client: {proxy: x}`, bad: true},
		{
			name: "azureBlobStorage, bad", bad: true,
			line: `type: azureBlobStorage, accountName: a, container: c, client: {proxy: x}`,
		},
		{name: "postgresql", line: `type: postgresql, uri: {fromEnv: U}, client: {maxConns: 2}`},
		{name: "postgresql, no section", line: `type: postgresql, uri: {fromEnv: U}`},
		{name: "postgresql, bad", line: `type: postgresql, uri: {fromEnv: U}, client: {maxConns: 9999}`, bad: true},
		{name: "mongodb", line: `type: mongodb, database: flags, uri: {fromEnv: U}, client: {maxPoolSize: 8}`},
		{name: "mongodb, no section", line: `type: mongodb, database: flags, uri: {fromEnv: U}`},
		{
			name: "mongodb, bad", bad: true,
			line: `type: mongodb, database: flags, uri: {fromEnv: U}, client: {maxPoolSize: 9999}`,
		},
		{name: "redis", line: `type: redis, addresses: ["h:1"], client: {minIdleConns: 2}`},
		{name: "redis, bad", line: `type: redis, addresses: ["h:1"], client: {readOnly: true}`, bad: true},
		{name: "valkey", line: `type: valkey, addresses: ["h:1"], client: {maxFlushDelay: 20us}`},
		{name: "valkey, bad", line: `type: valkey, addresses: ["h:1"], client: {disableCache: false}`, bad: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  v: {" + tt.line + "}\n"
			cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)

			err = storebuild.CheckClients(cfg)
			if !tt.bad {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
			assert.ErrorContains(t, err, wantPath)
		})
	}
}
