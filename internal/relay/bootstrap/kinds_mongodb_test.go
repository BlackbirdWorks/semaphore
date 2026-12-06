package bootstrap_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const mongoKindConns = `version: 2
connections:
  mg:
    type: mongodb
    uri: {fromEnv: USAGE_MONGO}
    database: usage
  r: {type: redis, addresses: ["localhost:6379"]}
`

// The bootstrap keeps its own copy of the longest prefix (it does not import the exporter and its driver): the rows
// "the longest prefix" and "a prefix that is too long" use the constant of the exporter, so the two cannot differ.
//
// TestExporterKinds_MongoDB: the mongodb exporter takes the retentions and buckets of the other usage kinds, a
// database and a prefix of letters, digits and underscores on a connection of type mongodb.
func TestExporterKinds_MongoDB(t *testing.T) {
	t.Parallel()

	const body = "kind: mongodb\n    eventType: usage\n    "

	tests := []struct {
		name       string
		body       string
		wantErr    error
		wantPath   string
		wantDetail string
	}{
		{name: "mongodb defaults", body: body + "connection: mg"},
		{
			name: "mongodb every setting",
			body: body + "connection: mg\n    keyPrefix: my_usage1\n    database: other\n    hourlyRetention: 24h\n" +
				"    dailyRetention: 720h\n    lastUsedRetention: 0s\n    dailyBuckets: false",
		},
		{
			name: "the longest prefix",
			body: body + "connection: mg\n    keyPrefix: " + strings.Repeat("x", mongoexporter.MaxKeyPrefix),
		},
		{
			name:     "without a connection",
			body:     body[:len(body)-4],
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{
			name: "a redis connection", body: body + "connection: r", wantErr: bootstrap.ErrWrongConnectionType,
			wantPath: pathExporterConn, wantDetail: `connection "r" is not of type mongodb`,
		},
		{
			name: "mongodb feature events", body: "kind: mongodb\n    eventType: feature\n    connection: mg",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporterEventType,
			wantDetail: "a mongodb exporter takes usage records only: set eventType: usage",
		},
		{
			name:       "a prefix that is too long",
			body:       body + "connection: mg\n    keyPrefix: " + strings.Repeat("x", mongoexporter.MaxKeyPrefix+1),
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter + ".keyPrefix",
			wantDetail: "1 to 183 characters",
		},
		{
			name:       "a prefix with a colon",
			body:       body + "connection: mg\n    keyPrefix: a:b",
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter + ".keyPrefix",
			wantDetail: "A-Z, a-z, 0-9 and _",
		},
		{
			name: "a database with a space", body: body + `connection: mg` + "\n    database: \"a b\"",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporter + ".database",
			wantDetail: "expected a MongoDB database name",
		},
		{
			name: "a table name", body: body + "connection: mg\n    tableName: a", wantErr: bootstrap.ErrNotAllowed,
			wantPath: pathExporter + ".tableName",
		},
		{
			name:       "mongodb both bucket kinds off",
			body:       body + "connection: mg\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter,
			wantDetail: "cannot both be false",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := mongoKindConns + "exporters:\n  e:\n    " + tt.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.ExporterMongoDB, cfg.Exporters["e"].Kind)

				return
			}

			found := findError(t, err, tt.wantErr, tt.wantPath)
			require.NotNil(t, found)
			assert.Contains(t, found.Detail, tt.wantDetail)
		})
	}
}
