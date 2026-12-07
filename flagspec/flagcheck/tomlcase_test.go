package flagcheck_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
)

const tomlHead = "[f1]\n[f1.variations]\nA = true\nB = false\n"

const (
	keyDisable       = "disable"
	keyDefaultRule   = "defaultRule"
	keyDisableUp     = "Disable"
	keyDefaultRuleUp = "DefaultRule"
)

func TestCheckTOMLKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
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
			wantFlag: "f1", wantFirst: "percentage", wantNext: "Percentage",
		},
		{
			name:     "the same field in the top table of a flag",
			body:     "[f1]\ndisable = true\nDisable = false\n",
			wantFlag: "f1", wantFirst: keyDisable, wantNext: keyDisableUp,
		},
		{
			name:     "the same table written twice with two spellings",
			body:     "[f1]\n[f1.defaultRule]\nvariation = \"A\"\n[f1.DefaultRule]\nname = \"x\"\n",
			wantFlag: "f1", wantFirst: keyDefaultRule, wantNext: keyDefaultRuleUp,
		},
		{
			name:     "in an element of an array of tables",
			body:     "[f1]\n[[f1.targeting]]\nquery = \"a\"\nQuery = \"b\"\n",
			wantFlag: "f1", wantFirst: "query", wantNext: "Query",
		},
		{
			name:     "in an inline table",
			body:     "[f1]\ndefaultRule = {variation = \"A\", Variation = \"B\"}\n",
			wantFlag: "f1", wantFirst: "variation", wantNext: "Variation",
		},
		{
			name:     "dotted keys",
			body:     "[f1]\ndefaultRule.variation = \"A\"\nDefaultRule.name = \"B\"\n",
			wantFlag: "f1", wantFirst: keyDefaultRule, wantNext: keyDefaultRuleUp,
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
			wantFlag: "f1", wantFirst: "query", wantNext: "Query",
		},
		{
			name: "a key that is no field, and keys under a value that is no table, are not this check's",
			body: "[f1]\nbogus = 1\nBogus = 2\ndisable = true\n[f1.variations.A.b]\nx = 1\n[f1.variations.A.B]\nx = 1\n",
		},
		{
			name:     "dotted keys of a flag in the root table",
			body:     "f1.disable = true\nf1.Disable = false\n",
			wantFlag: "f1", wantFirst: keyDisable, wantNext: keyDisableUp,
		},
		{
			name:     "deeper dotted keys of a flag in the root table",
			body:     "f1.defaultRule.variation = \"a\"\nf1.DefaultRule.variation = \"b\"\n",
			wantFlag: "f1", wantFirst: keyDefaultRule, wantNext: keyDefaultRuleUp,
		},
		{
			name:     "an inline table of a flag in the root table",
			body:     "f1 = {disable = true, Disable = false}\n",
			wantFlag: "f1", wantFirst: keyDisable, wantNext: keyDisableUp,
		},
		{
			name: "root keys of two flags that differ in case are two flags",
			body: "f1.disable = true\nF1.Disable = false\n",
		},
		{
			name:     "quoted keys",
			body:     "[\"f1\"]\n\"disable\" = true\n\"Disable\" = false\n",
			wantFlag: "f1", wantFirst: keyDisable, wantNext: keyDisableUp,
		},
		{
			name: "a table under an element of an array of tables",
			body: "[f1]\n[[f1.targeting]]\nquery = \"a\"\n[f1.targeting.percentage]\nA = 1\n" +
				"[f1.targeting.Percentage]\nA = 1\n",
			wantFlag:  "f1",
			wantFirst: "percentage",
			wantNext:  "Percentage",
		},
		{
			name:     "a flag key with a space and a line break is quoted",
			body:     "[\"a b\\nc\"]\ndisable = true\nDisable = false\n",
			wantFlag: "a b\nc", wantFirst: keyDisable, wantNext: keyDisableUp,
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
			if tt.wantFlag == "" {
				require.NoError(t, err)

				return
			}

			var got *flagcheck.CaseVariantKeyError

			require.ErrorAs(t, err, &got)
			require.ErrorIs(t, err, flagcheck.ErrInvalid)
			assert.Equal(t, fmt.Sprintf(
				`flag %q: the keys %q and %q name the same field and differ only in case`,
				tt.wantFlag, tt.wantFirst, tt.wantNext), err.Error())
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

	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{name: "one spelling of every key", body: good},
		{
			name: "a second spelling of a field", body: good + "Variation = \"B\"\n",
			wantErr: `flag "f1": the keys "variation" and "Variation" name the same field and differ only in case`,
		},
		{
			name: "a pair in the root table", body: "f2.disable = true\nf2.Disable = false\n" + good,
			wantErr: `flag "f2": the keys "disable" and "Disable" name the same field and differ only in case`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := flagcheck.Check([]byte(tt.body), "toml")
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, flagcheck.ErrInvalid)
			assert.Equal(t, tt.wantErr, err.Error())
		})
	}
}
