package storekit_test

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// formatPostgresKey writes the key of a flag set, the inverse of storekit.ParsePostgresKey.
func formatPostgresKey(got storekit.PostgresKey) string {
	var key strings.Builder

	if got.Schema != "" {
		key.WriteString(got.Schema + ".")
	}

	key.WriteString(got.Table)

	if got.Flagset != "" {
		key.WriteString("/" + got.Flagset)
	}

	return key.String() + ".json"
}

// identifierOK states, apart from the code under test, what a name in a key must be: UTF-8, no NUL, 1 to 63 bytes
// (PostgreSQL cuts a longer name, so two names that differ after the 63rd byte would address one table), and no
// separator of the key.
func identifierOK(name string) bool {
	return name != "" && len(name) <= 63 && utf8.ValidString(name) &&
		!strings.ContainsAny(name, "\x00./")
}

func flagsetOK(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsFunc(name, unicode.IsControl)
}

// FuzzParsePostgresKey checks two closed statements. (1) A key that is accepted is exactly the key of what it
// names: formatting the schema, the table and the flag set gives the key back, and each name is a valid identifier, so
// a separator inside a name can never move the split. (2) The key written for a triple of valid names is accepted and names that
// triple; for a triple with an invalid name (a dot or a slash in it, a NUL, 64 bytes) the key never names that triple.
func FuzzParsePostgresKey(f *testing.F) {
	for _, seed := range [][4]string{
		{"things.json", "app", "things", "team a"},
		{"app.things/m/n.json", "", "t", "m/n"},
		{"things/fä.json", "my app", "my-flags", "fä"},
		{"flags; DROP TABLE x --.json", "", `fl"ags`, ""},
		{"a.b.c.json", "a.b", "c", "x"},
		{"a.json/b.json", "a", "json", "b"},
		{"th\x00ings.json", "", "th\x00ings", "f\x00"},
		{strings.Repeat("t", 64) + ".json", strings.Repeat("s", 63), strings.Repeat("t", 63), ""},
		{"things/.json", "", "", ""},
	} {
		f.Add(seed[0], seed[1], seed[2], seed[3])
	}

	f.Fuzz(func(t *testing.T, key, schema, table, flagset string) {
		if got, ok := storekit.ParsePostgresKey(key); ok {
			assert.Equal(t, key, formatPostgresKey(got), "the key is the key of what it names")
			assert.True(t, identifierOK(got.Table), "table %q", got.Table)
			assert.True(t, got.Schema == "" || identifierOK(got.Schema), "schema %q", got.Schema)
			assert.True(t, got.Flagset == "" || flagsetOK(got.Flagset), "flag set %q", got.Flagset)
		} else {
			assert.Equal(t, storekit.PostgresKey{}, got, "a refused key names nothing")
		}

		want := storekit.PostgresKey{Schema: schema, Table: table, Flagset: flagset}
		valid := identifierOK(table) && (schema == "" || identifierOK(schema)) && (flagset == "" || flagsetOK(flagset))
		got, ok := storekit.ParsePostgresKey(formatPostgresKey(want))
		if valid {
			assert.True(t, ok, "%+v", want)
			assert.Equal(t, want, got)
		} else {
			assert.False(t, ok && got == want, "names that cannot be written in a key come back as written: %+v", want)
		}
	})
}
