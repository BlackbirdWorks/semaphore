package bootstrap_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const dynamoKindConns = `version: 2
connections:
  ddb:
    type: dynamodb
    region: eu-west-1
  r: {type: redis, addresses: ["localhost:6379"]}
`

// TestExporterKinds_DynamoDB: the dynamodb exporter takes the retentions and buckets of the other usage kinds and a
// table name on a connection of type dynamodb.
func TestExporterKinds_DynamoDB(t *testing.T) {
	t.Parallel()

	const body = "kind: dynamodb\n    eventType: usage\n    "

	tests := []struct {
		name       string
		body       string
		wantErr    error
		wantPath   string
		wantDetail string
	}{
		{name: "dynamodb defaults", body: body + "connection: ddb"},
		{
			name: "dynamodb every setting",
			body: body + "connection: ddb\n    tableName: my-usage.v1_2\n    hourlyRetention: 24h\n" +
				"    dailyRetention: 720h\n    lastUsedRetention: 0s\n    dailyBuckets: false",
		},
		{name: "the shortest table name", body: body + "connection: ddb\n    tableName: abc"},
		{name: "the longest table name", body: body + "connection: ddb\n    tableName: " + strings.Repeat("t", 255)},
		{
			name: "without a connection", body: body[:len(body)-4], wantErr: bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{
			name:       "dynamodb on a redis connection",
			body:       body + "connection: r",
			wantErr:    bootstrap.ErrWrongConnectionType,
			wantPath:   pathExporterConn,
			wantDetail: `connection "r" is not of type dynamodb`,
		},
		{
			name: "dynamodb feature events", body: "kind: dynamodb\n    eventType: feature\n    connection: ddb",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporterEventType,
			wantDetail: "a dynamodb exporter takes usage records only: set eventType: usage",
		},
		{
			name: "a table name that is too short", body: body + "connection: ddb\n    tableName: ab",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporter + ".tableName",
			wantDetail: "expected a DynamoDB table name",
		},
		{
			name:       "a dynamodb table name that is too long",
			body:       body + "connection: ddb\n    tableName: " + strings.Repeat("t", 256),
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter + ".tableName",
			wantDetail: "expected a DynamoDB table name",
		},
		{
			name: "a table name with a colon", body: body + "connection: ddb\n    tableName: a:b",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporter + ".tableName",
			wantDetail: "3 to 255 characters",
		},
		{
			name: "a key prefix", body: body + "connection: ddb\n    keyPrefix: a", wantErr: bootstrap.ErrNotAllowed,
			wantPath: pathExporter + ".keyPrefix",
		},
		{
			name: "a database", body: body + "connection: ddb\n    database: a", wantErr: bootstrap.ErrNotAllowed,
			wantPath: pathExporter + ".database",
		},
		{
			name:       "dynamodb both bucket kinds off",
			body:       body + "connection: ddb\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter,
			wantDetail: "cannot both be false",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := dynamoKindConns + "exporters:\n  e:\n    " + tt.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.ExporterDynamoDB, cfg.Exporters["e"].Kind)

				return
			}

			found := findError(t, err, tt.wantErr, tt.wantPath)
			require.NotNil(t, found)
			assert.Contains(t, found.Detail, tt.wantDetail)
		})
	}
}
