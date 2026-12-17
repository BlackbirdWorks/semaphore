package storename_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

// mongoTeam is the database of the collection rows.
const mongoTeam = "team"

func TestValidMongoDatabase(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "a plain name", in: "flags", want: true},
		{name: "digits, dash and underscore", in: "team-1_flags", want: true},
		{name: "the longest name", in: strings.Repeat("a", storename.MaxMongoDatabase), want: true},
		{name: "one byte too long", in: strings.Repeat("a", storename.MaxMongoDatabase+1)},
		{name: "no name", in: ""},
		{name: "a dot", in: "a.b"},
		{name: "a space", in: "a b"},
		{name: "slash in the name", in: "a/b/c"},
		{name: "a backslash", in: `a\b`},
		{name: "a dollar", in: "a$b"},
		{name: "a double quote", in: `a"b`},
		{name: "a star", in: "a*b"},
		{name: "an angle bracket", in: "a<b"},
		{name: "a colon", in: "a:b"},
		{name: "a pipe", in: "a|b"},
		{name: "a question mark", in: "a?b"},
		{name: "control byte", in: "a\x01b"},
		{name: "a NUL", in: "a\x00b"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, storename.ValidMongoDatabase(tcase.in))
		})
	}
}

func TestValidMongoCollection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		database string
		in       string
		want     bool
	}{
		{name: "a plain name", database: mongoTeam, in: "checkout", want: true},
		{name: "a dotted name", database: mongoTeam, in: "team.flags", want: true},
		{
			name:     "the longest namespace",
			database: "db",
			in:       strings.Repeat("c", storename.MaxMongoNamespace-3),
			want:     true,
		},
		{name: "one byte over the namespace", database: "db", in: strings.Repeat("c", storename.MaxMongoNamespace-2)},
		{name: "no name", database: mongoTeam, in: ""},
		{name: "a dollar", database: mongoTeam, in: "a$b"},
		{name: "slash in the name", database: mongoTeam, in: "a/b/c"},
		{name: "a backslash", database: mongoTeam, in: `a\b`},
		{name: "control byte", database: mongoTeam, in: "a\tb"},
		{name: "the system namespace", database: mongoTeam, in: "system.users"},
		{name: "a name that only starts like it", database: mongoTeam, in: "systems", want: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, storename.ValidMongoCollection(tcase.database, tcase.in))
		})
	}
}
