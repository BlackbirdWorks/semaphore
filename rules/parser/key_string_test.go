package parser_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// A rule on the targeting key is answered the same when the key is the reserved key of a Source (read as a string)
// and when it is an attribute of a map (read as a value).
func TestSource_KeyRulesMatchMapSource(t *testing.T) {
	t.Parallel()

	keys := []string{"", "user-1", "USER-1", "user-12", "Zed", "K", "café", "CAFÉ", "a\xffb"}
	rules := []string{
		`key eq "user-1"`, `key ne "user-1"`, `key sw "user"`, `key ew "-1"`, `key gt "user-1"`,
		`key lt "user-1"`, `key ge "user-1"`, `key le "user-1"`, `targetingKey eq "USER-1"`,
		`key eq "k"`, `key eq "café"`, `key co "ser"`, `key in ["user-1", "Zed"]`, `key eq ""`,
		`key eq "user-1" or key eq "zed"`, `key eq "zed" and a.b eq "y"`, `key eq "user-1" and a.b eq "user-1"`,
		`key ne "x" and missing.deep eq "user-1"`, `key pr`, `not (key sw "u")`,
	}

	for _, rule := range rules {
		for _, key := range keys {
			t.Run(rule+"/"+key, func(t *testing.T) {
				t.Parallel()

				eval, err := parser.NewEvaluator(rule)
				require.NoError(t, err)

				reserved := parser.Source{Key: key, Reserved: true}
				asMap := parser.Source{Attrs: map[string]any{"key": key, "targetingKey": key}}
				want, wantErr := eval.ProcessSource(&asMap)
				got, gotErr := eval.ProcessSource(&reserved)

				assert.Equal(t, wantErr, gotErr)
				assert.Equal(t, want, got)

				// the same Source again, and the answer of a rule that reads the key twice
				again, againErr := eval.ProcessSource(&reserved)
				assert.Equal(t, wantErr, againErr)
				assert.Equal(t, want, again)
			})
		}
	}
}
