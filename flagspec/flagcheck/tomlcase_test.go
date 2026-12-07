package flagcheck_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
)

const tomlHead = "[f1]\n[f1.variations]\nA = true\nB = false\n"

func TestCheckTOMLKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		wantErr   string
		wantFlag  string
		wantFirst string
		wantNext  string
	}{
		{
			name: "one spelling of every key",
			body: tomlHead + "[f1.defaultRule]\nvariation = \"A\"\n",
		},
		{
			name:     "a repeated known key in a table: the second spelling is refused",
			body:     tomlHead + "[f1.defaultRule]\npercentage = {A = 100}\nvariation = \"A\"\nPercentage = {A = 50}\n",
			wantErr:  `flag f1: the keys "percentage" and "Percentage" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "percentage", wantNext: "Percentage",
		},
		{
			name:     "the same field in the top table of a flag",
			body:     "[f1]\ndisable = true\nDisable = false\n",
			wantErr:  `flag f1: the keys "disable" and "Disable" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "disable", wantNext: "Disable",
		},
		{
			name:     "the same table written twice with two spellings",
			body:     "[f1]\n[f1.defaultRule]\nvariation = \"A\"\n[f1.DefaultRule]\nname = \"x\"\n",
			wantErr:  `flag f1: the keys "defaultRule" and "DefaultRule" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "defaultRule", wantNext: "DefaultRule",
		},
		{
			name:     "in an element of an array of tables",
			body:     "[f1]\n[[f1.targeting]]\nquery = \"a\"\nQuery = \"b\"\n",
			wantErr:  `flag f1: the keys "query" and "Query" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "query", wantNext: "Query",
		},
		{
			name:     "in an inline table",
			body:     "[f1]\ndefaultRule = {variation = \"A\", Variation = \"B\"}\n",
			wantErr:  `flag f1: the keys "variation" and "Variation" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "variation", wantNext: "Variation",
		},
		{
			name:     "dotted keys",
			body:     "[f1]\ndefaultRule.variation = \"A\"\nDefaultRule.name = \"B\"\n",
			wantErr:  `flag f1: the keys "defaultRule" and "DefaultRule" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "defaultRule", wantNext: "DefaultRule",
		},
		{
			name: "flags that differ only in case are two flags",
			body: "[Flag]\ndisable = true\n[flag]\nDisable = false\n[FLAG]\n[FLAG.variations]\nx = 1\nX = 2\n",
		},
		{
			name: "variation names, percentage keys and metadata keys may differ in case",
			body: "[f1]\n[f1.variations]\nA = 1\na = 2\n[f1.defaultRule.percentage]\nA = 50\na = 50\n" +
				"[f1.metadata]\nOwner = \"x\"\nowner = \"y\"\n",
		},
		{
			name: "the elements of an array of tables are each their own table",
			body: "[f1]\n[[f1.targeting]]\nquery = \"a\"\n[[f1.targeting]]\nQuery = \"b\"\n",
		},
		{
			name:     "in an inline table inside an array",
			body:     "[f1]\ntargeting = [{query = \"a\", Query = \"b\"}]\n",
			wantErr:  `flag f1: the keys "query" and "Query" name the same field and differ only in case`,
			wantFlag: "f1", wantFirst: "query", wantNext: "Query",
		},
		{
			name: "a key that is no field, and keys under a value that is no table, are not this check's",
			body: "[f1]\nbogus = 1\nBogus = 2\ndisable = true\n[f1.variations.A.b]\nx = 1\n[f1.variations.A.B]\nx = 1\n",
		},
		{
			name: "a file that does not parse is the decoder's to report",
			body: "[f1\nQuery = 1\nquery = 2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := flagcheck.CheckTOMLKeys([]byte(tt.body))
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			var got *flagcheck.CaseVariantKeyError

			require.ErrorAs(t, err, &got)
			require.ErrorIs(t, err, flagcheck.ErrInvalid)
			assert.Equal(t, tt.wantErr, err.Error())
			assert.Equal(t, tt.wantFlag, got.Flag)
			assert.Equal(t, tt.wantFirst, got.First)
			assert.Equal(t, tt.wantNext, got.Second)
		})
	}
}

// Check refuses such a file as a file, and still checks a file that has no such pair as before.
func TestCheck_TOMLCaseVariantKeys(t *testing.T) {
	t.Parallel()

	const good = "[f1]\n[f1.variations]\nA = true\nB = false\n[f1.defaultRule]\nvariation = \"A\"\n"

	require.NoError(t, flagcheck.Check([]byte(good), "toml"))

	err := flagcheck.Check([]byte(good+"Variation = \"B\"\n"), "toml")
	require.ErrorIs(t, err, flagcheck.ErrInvalid)
	assert.Equal(
		t,
		`flag f1: the keys "variation" and "Variation" name the same field and differ only in case`,
		err.Error(),
	)
}
