package bootstrap_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	mongoDocHead = "version: 2\nconnections:\n  db:\n    type: mongodb\n"
	mongoBody    = "    database: flags\n    uri: {fromEnv: MONGO_URI}\n"
)

func TestMongoDBConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest connection", doc: mongoDocHead + mongoBody},
		{
			name: "every setting of a mongodb connection",
			doc: mongoDocHead + mongoBody + "    maxRequestsPerSecond: 2\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n    timeouts: {request: 9s}\n",
		},
		{
			name:     "no URI",
			doc:      mongoDocHead + "    database: flags\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "connections.db.uri",
		},
		{
			name: "an inline URI is a secret in the file",
			doc: mongoDocHead + "    database: flags\n    uri: mongodb://u:" + testsecret.Decode(
				"Q0FOQVJZ",
			) + "@h\n",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: "connections.db.uri",
		},
		{
			name:     "no database",
			doc:      mongoDocHead + "    uri: {fromEnv: MONGO_URI}\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "connections.db.database",
		},
		{
			name:     "a database name with a dot",
			doc:      mongoDocHead + "    database: a.b\n    uri: {fromEnv: MONGO_URI}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.database",
		},
		{
			name:     "a mongodb TLS version that does not exist",
			doc:      mongoDocHead + mongoBody + "    tls: {minVersion: \"1.1\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.tls.minVersion",
		},
		{
			name:     "a mongodb request timeout above the bound",
			doc:      mongoDocHead + mongoBody + "    timeouts: {request: 11m}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.timeouts.request",
		},
		{
			name:     "a mongodb key of another kind",
			doc:      mongoDocHead + mongoBody + "    namespace: flags\n",
			wantErr:  bootstrap.ErrUnknownKey,
			wantPath: "connections.db.namespace",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeMongoDB, cfg.Connections["db"].Type())

				return
			}

			require.ErrorIs(t, err, tt.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tt.wantPath, perr.Path)
			assert.NotContains(t, err.Error(), "CANARY", "no message repeats a value")
		})
	}
}

func TestMongoDBConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(mongoDocHead+mongoBody), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["db"].Cloud.Mongo
	require.NotNil(t, conn)

	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.True(t, cfg.Connections["db"].KeyOnly(), "a collection is named by its key: no listing")
	assert.Zero(t, cfg.Connections["db"].MaxRequestsPerSecond())
	assert.True(t, conn.WatchEnabled(), "the change stream is on by default")
}

func TestMongoDBConnection_WatchEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
		want bool
	}{
		{name: "no setting", doc: mongoDocHead + mongoBody, want: true},
		{name: "on", doc: mongoDocHead + mongoBody + "    watch: true\n", want: true},
		{name: "off", doc: mongoDocHead + mongoBody + "    watch: false\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)

			assert.Equal(t, tt.want, cfg.Connections["db"].Cloud.Mongo.WatchEnabled())
		})
	}
}

// The connection prints no more than its type, and its URI is never in a dump.
func TestMongoDBConnection_Dumps(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(mongoDocHead+mongoBody+"    maxRequestsPerSecond: 4\n"),
		nil,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
	)
	require.NoError(t, err)

	asJSON, err := jsonv2.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	assert.Contains(t, string(asJSON), `"database":"flags"`)
	assert.Contains(t, string(asYAML), "database: flags")
	assert.Equal(t, "Connection{mongodb}", fmt.Sprintf("%v", cfg.Connections["db"]))
	assert.InDelta(t, 4, cfg.Connections["db"].MaxRequestsPerSecond(), 0)
}

// A mongodb connection names a collection by key, in the plain form (flags.sources) and nowhere else: the collection
// is a flag file, never a flag set file.
func TestFlagSources_MongoDBConnections(t *testing.T) {
	t.Parallel()

	const head = "version: 2\nconnections:\n  db: {type: mongodb, database: flags, uri: {fromEnv: U}}\n"

	for name, doc := range map[string]string{
		"mongodb flag files": head + "flags:\n  sources:\n    - {connection: db, key: flags.json}\n",
		"a dotted name":      head + "flags:\n  sources:\n    - {connection: db, key: team.flags.json}\n",
		"a plain entry":      head + "flags:\n  sources:\n    - {connection: db, key: flags.json}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)
		})
	}

	tests := []struct {
		name    string
		doc     string
		wantErr error
		wantMsg string
	}{
		{
			name:    "a prefix cannot be listed",
			doc:     head + "flags:\n  sources:\n    - {connection: db, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantMsg: "postgresql or dynamodb: it cannot be listed",
		},
		{
			name:    "a key without the .json suffix",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: flags.yaml}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: "<collection>.json",
		},
		{
			name:    "a collection of the system namespace",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: system.users.json}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: "collection name",
		},
		{
			name:    "a connection of this kind holds no flag set file",
			doc:     head + "flagSets:\n  sources:\n    - {connection: db, key: sets.json}\n",
			wantErr: bootstrap.ErrWrongConnectionType, wantMsg: "not of type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.ErrorIs(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), tt.wantMsg)
		})
	}
}
