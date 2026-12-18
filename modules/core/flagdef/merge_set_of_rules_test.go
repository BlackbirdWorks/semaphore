package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// An update whose name is empty names no rule: the unnamed rules of the flag stay as they are and the update is added.
func TestMergeSetOfRules_EmptyNameIsNoName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		updateName  *string
		wantResults []string
	}{
		{name: "empty name", updateName: new(""), wantResults: []string{"a", "b", "update"}},
		{name: "no name", updateName: nil, wantResults: []string{"a", "b", "update"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			initial := []flagdef.Rule{
				{VariationResult: new("a")},
				{Name: new(""), VariationResult: new("b")},
			}
			updates := []flagdef.Rule{{Name: tt.updateName, VariationResult: new("update")}}

			merged := *flagdef.MergeSetOfRules(initial, updates)

			got := make([]string, 0, len(merged))
			for _, rule := range merged {
				got = append(got, *rule.VariationResult)
			}

			assert.Equal(t, tt.wantResults, got)
		})
	}
}
