package storename

import (
	"strings"
	"unicode/utf8"
)

// MaxPostgresIdentifier is the longest name PostgreSQL keeps (NAMEDATALEN - 1), in bytes.
const MaxPostgresIdentifier = 63

// ValidPostgresIdentifier reports whether name may be used as a schema, table or column name of a flag source: any name
// that PostgreSQL accepts as a quoted identifier, as GO Feature Flag does: not empty, valid UTF-8, no NUL, at most
// [MaxPostgresIdentifier] bytes (PostgreSQL cuts a longer name without a word, so it would name another table). It is
// no protection against injection: the store quotes every name as an identifier, which doubles a quote and nothing in
// a quoted name ends it.
func ValidPostgresIdentifier(name string) bool {
	return name != "" && len(name) <= MaxPostgresIdentifier && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}
