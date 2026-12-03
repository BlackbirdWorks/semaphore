package storekit

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxPostgresIdentifier is the longest name PostgreSQL keeps (NAMEDATALEN - 1), in bytes.
const MaxPostgresIdentifier = 63

const (
	postgresKeySuffix = ".json"
	postgresFlagset   = "/"
	postgresSchemaSep = "."
)

// ValidPostgresIdentifier reports whether name may be used as a schema, table or column name of a flag source: an
// ASCII letter or underscore, then ASCII letters, digits, underscores or dollar signs, at most [MaxPostgresIdentifier]
// bytes. The rule is stricter than PostgreSQL's own: a name that passes it needs no escape, and the store quotes it as
// an identifier on top of that.
func ValidPostgresIdentifier(name string) bool {
	if name == "" || len(name) > MaxPostgresIdentifier {
		return false
	}

	for i := range len(name) {
		char := name[i]

		letter := char == '_' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
		if !letter && (i == 0 || (char < '0' || char > '9') && char != '$') {
			return false
		}
	}

	return true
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
// [ValidPostgresIdentifier]; the flag set is a value (a bind parameter), so only a control character or invalid UTF-8
// refuses it. It reports false for any other key.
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

	if !ValidPostgresIdentifier(out.Table) || qualified && !ValidPostgresIdentifier(out.Schema) {
		return PostgresKey{}, false
	}

	return out, true
}

func validFlagset(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsFunc(name, unicode.IsControl)
}
