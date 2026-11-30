package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// TestInternalFlag_UsesSegments checks which queries the flag takes for queries with segment terms: a word segment, or
// the name of the operation inside a string or a variable, is not a term.
func TestInternalFlag_UsesSegments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		want        bool
		wantInvalid bool
	}{
		{name: "a call", query: `key in segment("a")`, want: true},
		{name: "an invalid call is refused by the validation", query: `key in segment(a)`, wantInvalid: true},
		{name: "an attribute named segment", query: `segment eq "x"`},
		{name: "an attribute named segment in a list", query: `segment in ["a"]`},
		{name: "the text in a string", query: `name eq "segment(\"a\")"`},
		{name: "a nested attribute", query: `a.segment eq "x"`},
		{name: "a string that looks like a call", query: `k eq "segment(x)"`},
		{name: "no segment at all", query: `age gt 1`},
		{name: "json with the operation", query: `{"inSegment": [{"var": "k"}, "a"]}`, want: true},
		{
			name:  "json with the operation, nested",
			query: `{"and": [{"!": {"inSegment": [{"var": "k"}, "a"]}}]}`,
			want:  true,
		},
		{name: "json with the text in a string", query: `{"==": [{"var": "k"}, "inSegment"]}`},
		{name: "json with a variable named like it", query: `{"==": [{"var": "inSegment"}, 1]}`},
		{name: "json without it", query: `{"==": [{"var": "k"}, 1]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", tt.query))

			assert.Equal(t, tt.want, flag.UsesSegments(svc))

			err := flag.IsValid(svc)
			if tt.wantInvalid {
				require.ErrorContains(t, err, "segment")
			}
		})
	}
}

func TestSegmentStateConstantsAgreeWithTheParser(t *testing.T) {
	t.Parallel()

	assert.Equal(t, uint8(segment.Unknown), uint8(parser.SegmentUnknown))
	assert.Equal(t, uint8(segment.NotMember), uint8(parser.SegmentNotMember))
	assert.Equal(t, uint8(segment.Member), uint8(parser.SegmentMember))
}
