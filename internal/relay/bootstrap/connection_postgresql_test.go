package bootstrap_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"strings"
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
	pgURIPath = "connections.db.uri"
	pgKeyHint = "<table>.json"
	pgDocHead = "version: 2\nconnections:\n  db:\n    type: postgresql\n"
	pgBody    = "    uri: {fromEnv: PG_URI}\n"
)

func TestPostgreSQLConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest connection", doc: pgDocHead + pgBody},
		{
			name: "every setting of a postgresql connection",
			doc: pgDocHead + pgBody + "    maxRequestsPerSecond: 2\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n    timeouts: {request: 9s}\n" +
				"    columns: {flagName: key, flagset: fs, config: body}\n",
		},
		{
			name:     "no URI",
			doc:      pgDocHead + "    maxRequestsPerSecond: 2\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pgURIPath,
		},
		{
			name:     "an inline URI is a secret in the file",
			doc:      pgDocHead + "    uri: postgres://u:" + testsecret.Decode("Q0FOQVJZ") + "@h/db\n",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: pgURIPath,
		},
		{
			name: "columns that are quoted names: a dot, a dash, a statement",
			doc:  pgDocHead + pgBody + "    columns: {flagName: a.b, flagset: my-fs, config: 'x; DROP TABLE y --'}\n",
		},
		{
			name:     "a column name with a NUL",
			doc:      pgDocHead + pgBody + "    columns: {config: \"a\\0b\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.columns.config",
		},
		{
			name:     "a column name that is too long",
			doc:      pgDocHead + pgBody + "    columns: {flagName: " + strings.Repeat("c", 64) + "}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.columns.flagName",
		},
		{
			name:     "a postgresql TLS version that does not exist",
			doc:      pgDocHead + pgBody + "    tls: {minVersion: \"1.1\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.tls.minVersion",
		},
		{
			name:     "a postgresql request timeout above the bound",
			doc:      pgDocHead + pgBody + "    timeouts: {request: 11m}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.db.timeouts.request",
		},
		{
			name:     "a key of another kind",
			doc:      pgDocHead + pgBody + "    namespace: flags\n",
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
				assert.Equal(t, bootstrap.TypePostgreSQL, cfg.Connections["db"].Type())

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

func TestPostgreSQLConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(pgDocHead+pgBody), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["db"].Cloud.Postgres
	require.NotNil(t, conn)

	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.Nil(t, conn.Columns, "the columns of GO Feature Flag are the store's default")
	assert.True(t, cfg.Connections["db"].KeyOnly(), "a table is named by its key: no listing")
	assert.Zero(t, cfg.Connections["db"].MaxRequestsPerSecond())
}

// The connection prints no more than its type, and its URI is never in a dump.
func TestPostgreSQLConnection_Dumps(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(
			pgDocHead+pgBody+"    maxRequestsPerSecond: 4\n    columns: {config: body}\n",
		),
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

	assert.Contains(t, string(asJSON), `"config":"body"`)
	assert.Contains(t, string(asYAML), "config: body")
	assert.Equal(t, "Connection{postgresql}", fmt.Sprintf("%v", cfg.Connections["db"]))
	assert.InDelta(t, 4, cfg.Connections["db"].MaxRequestsPerSecond(), 0)
}

// A postgresql connection names a table by key, in the plain form (flags.sources) and nowhere else: the table is a flag
// file, never a flag set file.
func TestFlagSources_PostgreSQLConnections(t *testing.T) {
	t.Parallel()

	const head = "version: 2\nconnections:\n  db: {type: postgresql, uri: {fromEnv: U}}\n"

	for name, key := range map[string]string{
		"a table":                 "flags.json",
		"a table of a schema":     "app.flags.json",
		"the rows of a flag set":  "flags/team-a.json",
		"a flag set of a schema":  "app.flags/team a.json",
		"a name with a dollar":    "flags$1.json",
		"a name with a dash":      "my-flags.json",
		"a schema with a dash":    "my-app.my-flags.json",
		"a name with a quote":     `fl"ags.json`,
		"a name with a statement": "x; DROP TABLE y --.json",
		"a name that starts as 1": "1flags.json",
		"a name with a unicode":   "th\u00e4ngs.json",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			quoted := "'" + strings.ReplaceAll(key, "'", "''") + "'"

			_, err := bootstrap.Parse(
				[]byte(head+"flags:\n  sources:\n    - {connection: db, key: "+quoted+"}\n"),
				nil,
				bootstrap.LoadOptions{
					LookupEnv:          nil,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				},
			)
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
			wantErr: bootstrap.ErrInvalidValue, wantMsg: pgKeyHint,
		},
		{
			name:    "a dot in the table name cannot be written",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: a.b.c.json}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: pgKeyHint,
		},
		{
			name:    "a NUL in the table name",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: \"a\\0b.json\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: pgKeyHint,
		},
		{
			name:    "a table name that is too long",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: " + strings.Repeat("t", 64) + ".json}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: pgKeyHint,
		},
		{
			name:    "an empty flag set",
			doc:     head + "flags:\n  sources:\n    - {connection: db, key: \"flags/.json\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantMsg: pgKeyHint,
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

// Every invalid column name is reported, in the same order every time: flagName, flagset, config. The document is
// parsed many times: the order of a range over a small map is a rotation chosen at random for each loop, so one parse
// would pass about three times in four with the old code, and this many fail it every time.
func TestPostgreSQLConnection_ColumnErrorsInOrder(t *testing.T) {
	t.Parallel()

	const parses = 300

	doc := pgDocHead + pgBody + "    columns: {flagName: \"a\\0b\", flagset: \"a\\0b\", config: \"a\\0b\"}\n"

	parse := func() string {
		_, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
		require.ErrorIs(t, err, bootstrap.ErrInvalidValue)

		return err.Error()
	}

	first := parse()
	flagName := strings.Index(first, "columns.flagName")
	flagset := strings.Index(first, "columns.flagset")
	config := strings.Index(first, "columns.config")

	require.NotEqual(t, -1, flagName)
	require.NotEqual(t, -1, flagset)
	require.NotEqual(t, -1, config)
	assert.Less(t, flagName, flagset)
	assert.Less(t, flagset, config)

	for range parses {
		require.Equal(t, first, parse())
	}
}
