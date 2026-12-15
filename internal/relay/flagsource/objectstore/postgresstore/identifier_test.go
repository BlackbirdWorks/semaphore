package postgresstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// TestPostgresStore_Get_hostileNames: a table, a schema or a column named like a statement is one quoted identifier in
// the statement that reaches the server, the quote inside a name doubled, and nothing in a name ends the identifier.
func TestPostgresStore_Get_hostileNames(t *testing.T) {
	t.Parallel()

	const hostile = `x"; DROP TABLE flags; --`

	tests := []struct {
		name     string
		key      string
		schema   string
		table    string
		cols     postgresstore.Columns
		want     string
		flagname string
	}{
		{
			name: "a table that is a statement", key: hostile + ".json", table: hostile,
			want: guarded(`"flag_name"`, `"config"`, `"x""; DROP TABLE flags; --"`, ""),
		},
		{
			name: "a schema and a table that are statements", key: `s"; DROP SCHEMA public; --.` + hostile + ".json",
			schema: `s"; DROP SCHEMA public; --`, table: hostile,
			want: guarded(`"flag_name"`, `"config"`, `"s""; DROP SCHEMA public; --"."x""; DROP TABLE flags; --"`, ""),
		},
		{
			name: "columns that are statements", key: keyFlags, table: table,
			cols: postgresstore.Columns{FlagName: hostile, Config: `c"" OR 1=1 --`},
			want: guarded(`"x""; DROP TABLE flags; --"`, `"c"""" OR 1=1 --"`, `"flags"`, ""),
		},
		{
			name: "a flag set that is a statement is a value, not text", key: "flags/'; DROP TABLE flags; --.json", table: table,
			cols: postgresstore.Columns{Flagset: "fs"},
			want: guarded(`"flag_name"`, `"config"`, `"flags"`, `"fs"`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t, func(cfg *postgresstore.Config) { cfg.Columns = tt.cols })
			columns := pgfake.DefaultColumns()
			if tt.cols.FlagName != "" {
				columns.FlagName, columns.Config = tt.cols.FlagName, tt.cols.Config
			}

			if tt.cols.Flagset != "" {
				columns.Flagset = tt.cols.Flagset
			}

			srv.Define(tt.schema, tt.table, columns, goffRows()...)

			_, err := read(t.Context(), store, tt.key, "")
			require.NoError(t, err)

			require.Len(t, srv.Statements(), 1)
			assert.Equal(t, tt.want, srv.Statements()[0])

			if tt.cols.Flagset != "" {
				assert.Equal(t, [][]string{{"1048576", "'; DROP TABLE flags; --"}}, srv.Arguments())
			}
		})
	}
}
