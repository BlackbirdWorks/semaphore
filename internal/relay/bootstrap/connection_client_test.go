package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// The client section of a valkey and a redis connection is a mapping that the loader carries as written: the client
// adapter decodes it against the options of its library. The loader refuses what is no mapping and any other kind of
// connection that has a client section.
func TestConnectionClientSection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantClient map[string]any
		wantErr    error
		name       string
		doc        string
		wantPath   string
		redis      bool
	}{
		{
			name:       "valkey",
			doc:        "  v: {type: valkey, addresses: [\"h:1\"], client: {maxFlushDelay: 20us, selectDB: 2}}\n",
			wantClient: map[string]any{"maxFlushDelay": "20us", "selectDB": 2},
		},
		{
			name: "redis", doc: "  v: {type: redis, addresses: [\"h:1\"], client: {minIdleConns: 2, readOnly: true}}\n",
			wantClient: map[string]any{"minIdleConns": 2, "readOnly": true}, redis: true,
		},
		{name: "no client", doc: "  v: {type: valkey, addresses: [\"h:1\"]}\n"},
		{
			name: "a list", doc: "  v: {type: valkey, addresses: [\"h:1\"], client: [a]}\n",
			wantErr: bootstrap.ErrSyntax, wantPath: "connections.v.client",
		},
		{
			name: "a key twice", doc: "  v: {type: redis, addresses: [\"h:1\"], client: {a: 1, a: 2}}\n",
			wantErr: bootstrap.ErrDuplicateName, wantPath: "connections.v.client.a",
		},
		{
			name: "another kind", doc: "  v: {type: file, path: /x, client: {a: 1}}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.v.client",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n"+tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				var got *bootstrap.Error

				require.ErrorAs(t, err, &got)
				assert.Equal(t, tt.wantPath, got.Path)

				return
			}

			require.NoError(t, err)

			conn := cfg.Connections["v"]
			if tt.redis {
				assert.Equal(t, tt.wantClient, conn.Redis.Client)

				return
			}

			assert.Equal(t, tt.wantClient, conn.Valkey.Client)
		})
	}
}

// The client section of the HTTP and AWS kinds is carried as written, for each kind that builds such a client.
func TestConnectionClientSection_HTTPAndAWSKinds(t *testing.T) {
	t.Parallel()

	want := map[string]any{"maxIdleConns": 4, "idleConnTimeout": "30s"}
	section := ", client: {maxIdleConns: 4, idleConnTimeout: 30s}}\n"

	tests := []struct {
		got  func(conn bootstrap.Connection) map[string]any
		name string
		doc  string
	}{
		{
			name: "http", doc: "  v: {type: http, url: \"https://flags.example.com\"" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.HTTP.Client },
		},
		{
			name: "github", doc: "  v: {type: github, repositorySlug: a/b" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.GitHub.Client },
		},
		{
			name: "gitlab", doc: "  v: {type: gitlab, repositorySlug: a/b" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.GitLab.Client },
		},
		{
			name: "bitbucket", doc: "  v: {type: bitbucket, repositorySlug: a/b" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.Bitbucket.Client },
		},
		{
			name: "s3", doc: "  v: {type: s3, bucket: b, region: us-east-1" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.S3.Client },
		},
		{
			name: bootstrap.TypeKinesis, doc: "  v: {type: kinesis, stream: s, region: us-east-1" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Kinesis.Client },
		},
		{
			name: bootstrap.TypeSQS,
			doc:  "  v: {type: sqs, queueUrl: \"https://sqs.us-east-1.amazonaws.com/1/q\", region: us-east-1" + section,
			got:  func(c bootstrap.Connection) map[string]any { return c.SQS.Client },
		},
		{
			name: "postgresql", doc: "  v: {type: postgresql, uri: {fromEnv: PG_URI}" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.PostgreSQL().Client },
		},
		{
			name: bootstrap.TypeMongoDB,
			doc:  "  v: {type: mongodb, database: flags, uri: {fromEnv: MONGO_URI}" + section,
			got:  func(c bootstrap.Connection) map[string]any { return c.Cloud.MongoDB().Client },
		},
		{
			name: bootstrap.TypeGoogleStorage, doc: "  v: {type: googleStorage, bucket: b" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.GoogleStorage().Client },
		},
		{
			name: "azureBlobStorage", doc: "  v: {type: azureBlobStorage, accountName: a, container: c" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.AzureBlobStorage().Client },
		},
		{
			name: "dynamodb", doc: "  v: {type: dynamodb, region: us-east-1" + section,
			got: func(c bootstrap.Connection) map[string]any { return c.Cloud.Dynamo.Client },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n"+tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)
			assert.Equal(t, want, tt.got(cfg.Connections["v"]))
		})
	}
}
