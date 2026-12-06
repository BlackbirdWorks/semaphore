package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const pathExporter = "exporters.e"

// TestExporterKinds_Redis: the redis exporter takes the keys of the valkey exporter on a connection of type redis,
// and a connection of the other kind is refused with the name of the kind to use.
func TestExporterKinds_Redis(t *testing.T) {
	t.Parallel()

	const redis = "kind: redis\n    eventType: usage\n    "

	tests := []struct {
		name       string
		body       string
		wantErr    error
		wantPath   string
		wantDetail string
	}{
		{name: "redis defaults", body: redis + "connection: r"},
		{
			name: "redis with every setting",
			body: redis + "connection: r\n    keyPrefix: my:usage\n    hourlyRetention: 24h\n    dailyRetention: 720h\n" +
				"    lastUsedRetention: 0s\n    dailyBuckets: false",
		},
		{
			name:     "no connection",
			body:     redis[:len(redis)-4],
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{
			name: "a valkey connection", body: redis + "connection: v", wantErr: bootstrap.ErrWrongConnectionType,
			wantPath:   pathExporterConn,
			wantDetail: `connection "v" is of type valkey: use kind: valkey for it, or name a connection of type redis`,
		},
		{
			name: "an s3 connection", body: redis + "connection: s", wantErr: bootstrap.ErrWrongConnectionType,
			wantPath: pathExporterConn, wantDetail: `connection "s" is not of type redis`,
		},
		{
			name: "feature events", body: "kind: redis\n    eventType: feature\n    connection: r",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathExporterEventType,
			wantDetail: "a redis exporter takes usage records only: set eventType: usage",
		},
		{
			name:       "a brace in the prefix",
			body:       redis + "connection: r\n    keyPrefix: 'a}'",
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   "exporters.e.keyPrefix",
			wantDetail: "must not contain { or }",
		},
		{
			name:       "both bucket kinds off",
			body:       redis + "connection: r\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantErr:    bootstrap.ErrInvalidValue,
			wantPath:   pathExporter,
			wantDetail: "hourlyBuckets and dailyBuckets cannot both be false",
		},
		{
			name:     "a redis key of a bucket exporter",
			body:     redis + "connection: r\n    bucket: b",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: pathExporterBucket,
		},
		{
			name:       "a valkey exporter on a redis connection",
			body:       "kind: valkey\n    eventType: usage\n    connection: r",
			wantErr:    bootstrap.ErrWrongConnectionType,
			wantPath:   pathExporterConn,
			wantDetail: `connection "r" is of type redis: use kind: redis for it, or name a connection of type valkey`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := kindConns + "exporters:\n  e:\n    " + tt.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.ExporterRedis, cfg.Exporters["e"].Kind)

				return
			}

			found := findError(t, err, tt.wantErr, tt.wantPath)
			require.NotNil(t, found)
			assert.Contains(t, found.Detail, tt.wantDetail)
		})
	}
}
