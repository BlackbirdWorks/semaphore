package dto_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

// tomlFlags is count flags, t-0 to t-(count-1), in the shapes of a real file: a table, a sub-table, an array of tables.
func tomlFlags(count int, tail func(i int) string) string {
	var doc strings.Builder

	for i := range count {
		fmt.Fprintf(
			&doc,
			"# flag %d\n[t-%d]\ntrackEvents = %t\n[t-%d.variations]\nA = true\nB = false\n",
			i,
			i,
			i%4 == 0,
			i,
		)

		switch i % 3 {
		case 0:
			fmt.Fprintf(&doc, "[t-%d.defaultRule]\nvariation = \"A\"\n", i)
		case 1:
			fmt.Fprintf(
				&doc,
				"[[t-%d.targeting]]\nquery = 'age gt %d'\nvariation = \"A\"\n[t-%d.defaultRule]\nvariation = \"B\"\n",
				i,
				i,
				i,
			)
		default:
			fmt.Fprintf(&doc, "[t-%d.defaultRule.percentage]\nA = 30\nB = 70\n", i)
		}

		if tail != nil {
			_, _ = doc.WriteString(tail(i))
		}
	}

	return doc.String()
}

// A flag file is read as the library reads it whole: the flags, and the error with its position.
func TestConvertToFlagStructTOMLGroups(t *testing.T) {
	t.Parallel()

	const many = 200 // more than three groups

	tests := []struct {
		name string
		doc  string
	}{
		{name: "many flags", doc: tomlFlags(many, nil)},
		{name: "a group size of flags", doc: tomlFlags(64, nil)},
		{name: "one more than a group", doc: tomlFlags(65, nil)},
		{name: "one flag", doc: tomlFlags(1, nil)},
		{name: "no flag", doc: "# nothing\n"},
		{name: "a key before the first table", doc: "x = 1\n" + tomlFlags(many, nil)},
		{name: "a flag written in two places that touch", doc: tomlFlags(many, nil) + "[t-199.variations]\nA = 1\n"},
		{name: "a flag written in two places apart", doc: tomlFlags(many, nil) + "[t-3.metadata]\nowner = \"x\"\n"},
		{name: "a table written twice", doc: tomlFlags(many, nil) + "[t-0]\ntrackEvents = true\n"},
		{
			name: "a table header in a string",
			doc: tomlFlags(many, func(i int) string {
				if i%50 == 7 {
					return fmt.Sprintf("[t-%d.metadata]\nnote = \"\"\"\n[t-%d]\n[x]\n\"\"\"\n", i, 0)
				}

				return ""
			}),
		},
		{
			name: "a wrong value late",
			doc: tomlFlags(many, func(i int) string {
				if i == 150 {
					return fmt.Sprintf("[t-%d.defaultRule]\nvariation = 5\n", i)
				}

				return ""
			}),
		},
		{name: "a syntax error late", doc: tomlFlags(many, nil) + "[broken\n"},
		{
			name: "a date",
			doc: tomlFlags(many, func(i int) string {
				if i == 130 {
					return fmt.Sprintf("[[t-%d.scheduledRollout]]\ndate = 2030-01-01T12:00:00\n", i)
				}

				return ""
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var want map[string]dto.DTO

			dec := toml.NewDecoder(strings.NewReader(tt.doc))
			dec.EnableUnmarshalerInterface()
			wantErr := dec.Decode(&want)

			got, err := dto.ConvertToFlagStruct([]byte(tt.doc), "toml")
			if wantErr != nil {
				require.ErrorContains(t, err, wantErr.Error())

				return
			}

			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

// The time of a flag file grows with its length: ten times the flags cost less than thirty times the time.
func TestConvertToFlagStructTOMLScales(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("a timing relation")
	}

	took := func(count int) time.Duration {
		doc := []byte(tomlFlags(count, nil))
		best := time.Duration(1<<63 - 1)

		for range 3 {
			//idioms:allow wallclock: measures real wall-clock elapsed duration
			start := time.Now()
			_, err := dto.ConvertToFlagStruct(doc, "toml")
			require.NoError(t, err)

			best = min(best, time.Since(start))
		}

		return best
	}

	small, large := took(1000), took(10000)

	assert.Less(t, large, 30*small, "1,000 flags took %s, 10,000 flags took %s", small, large)
}
