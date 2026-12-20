package bootstrap_test

import (
	"encoding/json/v2"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	dynamoDocHead = "version: 2\nconnections:\n  db:\n    type: dynamodb\n"
	dynamoBody    = "    region: us-east-1\n"
)

func TestDynamoDBConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest dynamodb connection", doc: dynamoDocHead + dynamoBody},
		{
			name: "every setting of a dynamodb connection",
			doc: dynamoDocHead + dynamoBody + "    endpoint: http://127.0.0.1:8000\n    maxRequestsPerSecond: 2\n" +
				"    retry: {maxAttempts: 2, maxBackoff: 1s}\n    timeouts: {connect: 3s, request: 9s}\n" +
				"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n",
		},
		{name: "no region", doc: dynamoDocHead, wantErr: bootstrap.ErrMissingValue, wantPath: "connections.db.region"},
		{
			name:     "an endpoint that is no URL",
			doc:      dynamoDocHead + dynamoBody + "    endpoint: not-a-url\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.endpoint",
		},
		{
			name:     "too many attempts",
			doc:      dynamoDocHead + dynamoBody + "    retry: {maxAttempts: 99}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.retry.maxAttempts",
		},
		{
			name: "an inline secret key",
			doc: dynamoDocHead + dynamoBody +
				"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: CANARY}\n",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: "connections.db.credentials.secretAccessKey",
		},
		{
			name:     "a key of another kind",
			doc:      dynamoDocHead + dynamoBody + "    bucket: flags\n",
			wantErr:  bootstrap.ErrUnknownKey,
			wantPath: "connections.db.bucket",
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
				assert.Equal(t, bootstrap.TypeDynamoDB, cfg.Connections["db"].Type())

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

func TestDynamoDBConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(dynamoDocHead+dynamoBody), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["db"]
	require.NotNil(t, conn.Cloud.DynamoDB())

	assert.True(t, conn.KeyOnly(), "a table is named by its key: no listing")
	assert.Zero(t, conn.MaxRequestsPerSecond())
	assert.Equal(t, 3, *conn.Cloud.Dynamo.Retry.MaxAttempts)
}

func TestDynamoDBConnection_Dumps(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(dynamoDocHead+dynamoBody+"    maxRequestsPerSecond: 4\n"), nil, bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
	)
	require.NoError(t, err)

	asJSON, err := json.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	assert.Contains(t, string(asJSON), `"type":"dynamodb"`)
	assert.Contains(t, string(asYAML), "type: dynamodb")
	assert.Equal(t, "Connection{dynamodb}", fmt.Sprintf("%v", cfg.Connections["db"]))
	assert.InDelta(t, 4, cfg.Connections["db"].MaxRequestsPerSecond(), 0)
}

// A dynamodb connection names a table by key, in the plain form (flags.sources): the table is a flag file, never a flag
// set file.
func TestFlagSources_DynamoDBConnections(t *testing.T) {
	t.Parallel()

	const head = "version: 2\nconnections:\n  db: {type: dynamodb, region: us-east-1}\n"

	for name, doc := range map[string]string{
		"a file":        head + "flags:\n  sources:\n    - {connection: db, key: flags.json}\n",
		"a dotted name": head + "flags:\n  sources:\n    - {connection: db, key: team.flags-v2.json}\n",
		"a short name":  head + "flags:\n  sources:\n    - {connection: db, key: ab.json}\n",
		"a path":        head + "flags:\n  sources:\n    - {connection: db, key: dir/flags.json}\n",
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
			name:    "files cannot be listed",
			doc:     head + "flags:\n  sources:\n    - {connection: db, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantMsg: "or dynamodb: it cannot be listed",
		},
		{
			name:    "a table key without the .json suffix",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: flags.yaml}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: "<file>.json",
		},
		{
			name:    "a file name that is empty",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: .json}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: "file name is empty",
		},
		{
			name:    "a dynamodb connection holds no flag set file",
			doc:     head + "flagSets:\n  sources:\n    - {connection: db, key: sets.json}\n",
			wantErr: bootstrap.ErrWrongConnectionType, wantMsg: "is not of type",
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

// The table of the connection is one setting; a name that DynamoDB refuses is refused at the start.
func TestDynamoDBConnection_Table(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		table     string
		wantTable string
		wantErr   bool
	}{
		{name: "no table", wantTable: ""},
		{name: "a named table", table: "my_flags", wantTable: "my_flags"},
		{name: "too short", table: "ab", wantErr: true},
		{name: "a slash", table: "a/b", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  db: {type: dynamodb, region: us-east-1, table: \"" + tt.table + "\"}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			if tt.wantErr {
				require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
				assert.Contains(t, err.Error(), "connections.db.table")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantTable, cfg.Connections["db"].Cloud.DynamoDB().Table)
		})
	}
}

// The default of the table in the schema is the default of the store: one name, two places.
func TestDynamoDBConnection_TableDefault(t *testing.T) {
	t.Parallel()

	field, found := reflect.TypeFor[bootstrap.DynamoDBConnection]().FieldByName("Table")
	require.True(t, found)
	assert.Contains(t, field.Tag.Get("jsonschema"), "default="+dynamokey.DefaultTable)
}
