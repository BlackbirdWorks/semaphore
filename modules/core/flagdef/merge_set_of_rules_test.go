package flagdef_test

import (
	"math/rand/v2"
	"slices"
	"strconv"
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

// referenceMergeSetOfRules is MergeSetOfRules as it was before the names of the edited rules were kept in a set: the
// reference of the differential test.
func referenceMergeSetOfRules(initialRules, updates []flagdef.Rule) *[]flagdef.Rule {
	collection := initialRules
	modified := make(map[string]flagdef.Rule, 0)

	for _, update := range updates {
		if name := update.GetName(); name != "" {
			modified[name] = update
		}
	}

	mergedUpdates := make([]string, 0)

	for index, rule := range collection {
		if update, ok := modified[rule.GetName()]; ok {
			rule.MergeRules(update)
			collection[index] = rule
			mergedUpdates = append(mergedUpdates, rule.GetName())
		}
	}

	for _, update := range updates {
		if !slices.Contains(mergedUpdates, update.GetName()) {
			collection = append(collection, update)
		}
	}

	return &collection
}

func TestMergeSetOfRules_MatchesTheReferenceOnRandomSets(t *testing.T) {
	t.Parallel()

	random := rand.New(rand.NewPCG(3, 5))
	names := []*string{nil, new(""), new("a"), new("b"), new("c"), new("d"), new("e"), new("f")}

	makeRules := func(prefix string, count int) []flagdef.Rule {
		rules := make([]flagdef.Rule, count)

		for i := range rules {
			rules[i] = flagdef.Rule{
				Name:            names[random.IntN(len(names))],
				VariationResult: new(prefix + strconv.Itoa(i)),
			}

			if random.IntN(3) == 0 {
				rules[i].Disable = new(random.IntN(2) == 0)
			}
		}

		return rules
	}

	for range 500 {
		initial := makeRules("i", random.IntN(8))
		updates := makeRules("u", random.IntN(8))

		want := *referenceMergeSetOfRules(slices.Clone(initial), slices.Clone(updates))
		got := *flagdef.MergeSetOfRules(slices.Clone(initial), slices.Clone(updates))

		assert.Equal(t, want, got)
	}

	assert.Empty(t, *flagdef.MergeSetOfRules(nil, nil))
	assert.Empty(t, *flagdef.MergeSetOfRules([]flagdef.Rule{}, []flagdef.Rule{}))
}
