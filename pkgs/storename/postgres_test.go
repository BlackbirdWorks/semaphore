package storename_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

// pgTable is the table of the rows of the PostgreSQL names.
const pgTable = "things"

func TestValidPostgresIdentifier(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "a lower case name", in: pgTable, want: true},
		{name: "mixed case, digits, underscore and dollar", in: "_Team_1$flags", want: true},
		{name: "a name that starts with a digit", in: "1flags", want: true},
		{name: "a dash", in: "my-flags", want: true},
		{name: "a space in the name", in: "my flags", want: true},
		{name: "a double quote", in: `a"b`, want: true},
		{name: "a single quote", in: "a'b", want: true},
		{name: "a statement", in: "flags; DROP TABLE x --", want: true},
		{name: "a dot in the name", in: "a.c", want: true},
		{name: "unicode letters", in: "th\u00e4ngs", want: true},
		{name: "a newline", in: "a\vb", want: true},
		{name: "the longest name", in: strings.Repeat("a", storename.MaxPostgresIdentifier), want: true},
		{
			name: "the longest name in unicode",
			in:   strings.Repeat("\u00e4", storename.MaxPostgresIdentifier/2),
			want: true,
		},
		{name: "one byte too long", in: strings.Repeat("a", storename.MaxPostgresIdentifier+1)},
		{name: "a name of unicode over the bytes", in: strings.Repeat("\u00e4", storename.MaxPostgresIdentifier/2+1)},
		{name: "an empty name", in: ""},
		{name: "a NUL", in: "a\x00b"},
		{name: "invalid UTF-8", in: "a\xffb"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, storename.ValidPostgresIdentifier(tcase.in))
		})
	}
}
