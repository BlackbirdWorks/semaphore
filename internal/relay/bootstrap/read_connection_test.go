package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const pathReadConn = "exporters.e.readConnection"

const readConnHead = `version: 2
connections:
  primary: {type: valkey, addresses: ["primary.example.internal:6379"]}
  local: {type: valkey, addresses: ["local.example.internal:6379"]}
  rprimary: {type: redis, addresses: ["primary.example.internal:6379"]}
  rlocal: {type: redis, addresses: ["local.example.internal:6379"]}
  files: {type: s3, bucket: b, region: eu-west-1}
exporters:
`

func TestExporter_ReadConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		exporter string
		wantPath string
		want     string
	}{
		{
			name:     "a valkey exporter reads through another valkey connection",
			exporter: "{kind: valkey, connection: primary, readConnection: local, eventType: usage}",
			want:     "local",
		},
		{
			name:     "a redis exporter reads through another redis connection",
			exporter: "{kind: redis, connection: rprimary, readConnection: rlocal, eventType: usage}",
			want:     "rlocal",
		},
		{
			name:     "unset: nothing is read through another connection",
			exporter: "{kind: valkey, connection: primary, eventType: usage}",
			want:     "",
		},
		{
			name:     "no such connection",
			exporter: "{kind: valkey, connection: primary, readConnection: nope, eventType: usage}",
			wantErr:  bootstrap.ErrDanglingReference, wantPath: pathReadConn,
		},
		{
			name:     "a connection of another type than the exporter",
			exporter: "{kind: valkey, connection: primary, readConnection: rlocal, eventType: usage}",
			wantErr:  bootstrap.ErrWrongConnectionType, wantPath: pathReadConn,
		},
		{
			name:     "a valkey connection for a redis exporter",
			exporter: "{kind: redis, connection: rprimary, readConnection: local, eventType: usage}",
			wantErr:  bootstrap.ErrWrongConnectionType, wantPath: pathReadConn,
		},
		{
			name:     "a kind that has no reader of this kind",
			exporter: "{kind: s3, connection: files, readConnection: local}",
			wantErr:  bootstrap.ErrNotAllowed, wantPath: pathReadConn,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(readConnHead+"  e: "+tt.exporter+"\n"), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				var perr *bootstrap.Error

				require.ErrorAs(t, err, &perr)
				assert.Equal(t, tt.wantPath, perr.Path)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Exporters["e"].ReadConnection)
		})
	}
}
