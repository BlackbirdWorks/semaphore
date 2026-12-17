package storekit

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

const (
	postgresKeySuffix = ".json"
	postgresFlagset   = "/"
	postgresSchemaSep = "."
)

// validKeyName reports whether name can be written in a key: a name of the database that has no dot and no slash, which
// the key uses to tell the schema, the table and the flag set apart.
func validKeyName(name string) bool {
	return storename.ValidPostgresIdentifier(name) && !strings.ContainsAny(name, postgresSchemaSep+postgresFlagset)
}

// PostgresKey is the flag set that a key of a postgresql connection names.
type PostgresKey struct {
	// Schema is the schema of the table; empty for the search path of the connection.
	Schema string
	// Table is the table that holds the flags, one row for each flag.
	Table string
	// Flagset selects the rows of one flag set of the table; empty for every row.
	Flagset string
}

// ParsePostgresKey reads the key of a flag set of a postgresql connection: <table>.json, <schema>.<table>.json, and
// with the flag set column <table>/<flagset>.json or <schema>.<table>/<flagset>.json. The names are checked with
// [storename.ValidPostgresIdentifier] and have no dot and no slash: a table or schema whose name has one cannot be written in a
// key. The flag set is a value (a bind parameter), so only a control character or invalid UTF-8 refuses it. It
// reports false for any other key.
func ParsePostgresKey(key string) (PostgresKey, bool) {
	body, found := strings.CutSuffix(key, postgresKeySuffix)
	if !found {
		return PostgresKey{}, false
	}

	relation, flagset, hasFlagset := strings.Cut(body, postgresFlagset)
	if hasFlagset && !validFlagset(flagset) {
		return PostgresKey{}, false
	}

	out := PostgresKey{Flagset: flagset}

	schema, table, qualified := strings.Cut(relation, postgresSchemaSep)
	if qualified {
		out.Schema, out.Table = schema, table
	} else {
		out.Table = relation
	}

	if !validKeyName(out.Table) || qualified && !validKeyName(out.Schema) {
		return PostgresKey{}, false
	}

	return out, true
}

func validFlagset(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsFunc(name, unicode.IsControl)
}
