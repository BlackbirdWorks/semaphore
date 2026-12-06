package bootstrap_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const pgKindConns = `version: 2
connections:
  pg:
    type: postgresql
    uri: {fromEnv: USAGE_PG}
  r: {type: redis, addresses: ["localhost:6379"]}
`

// TestExporterKinds_PostgreSQL: the postgresql exporter takes the retentions and buckets of the other usage kinds and
// a table name on a connection of type postgresql.
func TestExporterKinds_PostgreSQL(t *testing.T) {
	t.Parallel()

	const body = "kind: postgresql\n    eventType: usage\n    "

	tests := []struct {
		name       string
		body       string
		wantErr    error
		wantPath   string
		wantDetail string
	}{
		{name: "defaults", body: body + "connection: pg"},
		{
			name: "postgres with every setting",
			body: body + "connection: pg\n    tableName: my_usage\n    hourlyRetention: 24h\n    dailyRetention: 720h\n" +
				"    lastUsedRetention: 0s\n    dailyBuckets: false",
		},
		{name: "the longest table name", body: body + "connection: pg\n    tableName: " + strings.Repeat("x", 55)},
		// the exporter quotes every name, so a name with a hyphen is a valid table name
		{name: "a table name with a hyphen", body: body + "connection: pg\n    tableName: a-b"},
		{
			name:     "postgres without a connection",
			body:     body[:len(body)-4],
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{
			name: "a redis connection", body: body + "connection: r", wantErr: bootstrap.ErrWrongConnectionType,
			wantPath: pathExporterConn, wantDetail: `connection "r" is not of type postgresql`,
		},
		{
			name: "feature events", body: "kind: postgresql\n    eventType: feature\n    connection: pg",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporterEventType,
			wantDetail: "a postgresql exporter takes usage records only: set eventType: usage",
		},
		{
			name:       "a table name that is too long",
			body:       body + "connection: pg\n    tableName: " + strings.Repeat("x", 56),
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   "exporters.e.tableName",
			wantDetail: "expected a PostgreSQL name of at most 55 bytes",
		},
		{
			name: "a key prefix", body: body + "connection: pg\n    keyPrefix: a", wantErr: bootstrap.ErrNotAllowed,
			wantPath: pathExporter + ".keyPrefix",
		},
		{
			name:       "both bucket kinds off",
			body:       body + "connection: pg\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter,
			wantDetail: "hourlyBuckets and dailyBuckets cannot both be false",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := pgKindConns + "exporters:\n  e:\n    " + tt.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.ExporterPostgreSQL, cfg.Exporters["e"].Kind)

				return
			}

			found := findError(t, err, tt.wantErr, tt.wantPath)
			require.NotNil(t, found)
			assert.Contains(t, found.Detail, tt.wantDetail)
		})
	}
}
