package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	invalidJSONQuery   = `{"==": [{"var": "key"}, "abc"]`
	multiLineVarKeyAbc = "{\n  \"==\": [{\"var\": \"key\"}, \"abc\"]\n}"
)

func TestRule_GetQueryFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		want  flagdef.QueryFormat
		// wantVariation is the variation of a rule with the query for the user abc: empty when the rule does not apply
		wantVariation string
	}{
		{name: "nikunjy query", query: keyEqAbc, want: flagdef.NikunjyQueryFormat, wantVariation: "A"},
		{name: "jsonlogic query", query: varKeyAbc, want: flagdef.JSONLogicQueryFormat, wantVariation: "A"},
		{
			name:          "multi-line jsonlogic",
			query:         multiLineVarKeyAbc,
			want:          flagdef.JSONLogicQueryFormat,
			wantVariation: "A",
		},
		{
			name:  "newline in a json string",
			query: "{\"==\": [{\"var\": \"key\"}, \"a\nbc\"]}",
			want:  flagdef.NikunjyQueryFormat,
		},
		{
			name:  "operands on consecutive lines",
			query: "{\"in\": [{\"var\": \"n\"}, [1\n2]]}",
			want:  flagdef.NikunjyQueryFormat,
		},
		{
			name:  "invalid json",
			query: invalidJSONQuery,
			want:  flagdef.NikunjyQueryFormat,
		},
		{name: "blank", query: "", want: flagdef.NikunjyQueryFormat, wantVariation: "A"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := flagdef.Rule{Query: &tt.query, VariationResult: new("A")}

			assert.Equal(t, tt.want, r.GetQueryFormat(), "validation")

			got, _ := r.Evaluate(
				flagdef.NewService(),
				fixtures.UserKeyAbc,
				ffcontext.NewEvaluationContext(fixtures.UserKeyAbc),
				fixtures.FlagKeyBare,
				false,
			)
			assert.Equal(t, tt.wantVariation, got, "evaluation reads the query in the same format")
		})
	}
}

func TestRule_GetTrimmedQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "nikunjy query", query: keyEqAbc, want: keyEqAbc},
		{name: "jsonlogic query", query: varKeyAbc, want: varKeyAbc},
		{name: "multi-line jsonlogic is kept as written", query: multiLineVarKeyAbc, want: multiLineVarKeyAbc},
		{name: "invalid json", query: invalidJSONQuery, want: invalidJSONQuery},
		{name: "empty", query: "", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := flagdef.Rule{Query: &tt.query}

			assert.Equal(t, tt.want, r.GetTrimmedQuery())
		})
	}
}
