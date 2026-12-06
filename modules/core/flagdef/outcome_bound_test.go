package flagdef_test

import (
	"strconv"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// keyedMetadata is metadata of keys string entries.
func keyedMetadata(keys int) map[string]any {
	meta := make(map[string]any, keys)
	for i := range keys {
		meta["key-"+strconv.Itoa(i)] = "value-" + strconv.Itoa(i)
	}

	return meta
}

// The metadata that a flag shares is bounded: the map of a named rule is shared while the named rules times the entries
// of one answer (own keys and the rule name) stay at most 64, else it is built for each answer, as it was before the
// maps were shared. The answers that add nothing share the map of the flag at any size, and every answer has the same
// content either way.
func TestInternalFlag_SharedOutcomeMetadataIsBounded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// keys are the own entries of the flag, the flag has one named and one unnamed rule
		keys int
		// wantNamedShared tells whether the answer of the named rule holds a map of the flag
		wantNamedShared bool
	}{
		{name: "no key", keys: 0, wantNamedShared: true},
		{name: "five keys", keys: 5, wantNamedShared: true},
		{name: "the bound", keys: 63, wantNamedShared: true},
		{name: "over the bound", keys: 64, wantNamedShared: false},
		{name: "far over the bound", keys: 500, wantNamedShared: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := outcomeFlag(keyedMetadata(tt.keys), false)
			require.NoError(t, flag.IsValid(svc))

			answer := func(user string) flagdef.ResolutionDetails {
				ctx := ffcontext.NewEvaluationContextBuilder(user).Build()
				_, res := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

				return res
			}

			wantNamed := keyedMetadata(tt.keys)
			wantNamed[ruleNameKey] = ruleNamed

			named1, named2 := answer(namedUser), answer(namedUser)
			assert.Equal(t, wantNamed, named1.Metadata)
			assert.Equal(t, tt.wantNamedShared, named1.MetadataShared)
			assert.Equal(t, tt.wantNamedShared, pointerOf(named1.Metadata) == pointerOf(named2.Metadata))

			for _, user := range []string{"plain-user", segOther} {
				one, two := answer(user), answer(user)
				assert.Equal(t, keyedMetadata(tt.keys), one.Metadata)
				assert.True(t, one.MetadataShared, "an answer that adds nothing shares the map of the flag: %s", user)
				assert.Equal(t, pointerOf(one.Metadata), pointerOf(two.Metadata))
			}
		})
	}
}

// Many named rules count too: ten rules with six keys is over the bound, ten with five is not.
func TestInternalFlag_SharedOutcomeMetadataIsBoundedByRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		keys       int
		wantShared bool
	}{
		{name: "ten rules, five keys", keys: 5, wantShared: true},
		{name: "ten rules, six keys", keys: 6, wantShared: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			meta := keyedMetadata(tt.keys)
			rules := make([]flagdef.Rule, 10)

			for i := range rules {
				rules[i] = flagdef.Rule{
					Name: new("rule-" + strconv.Itoa(i)), Query: new(`key eq "user-` + strconv.Itoa(i) + `"`),
					VariationResult: new("on"),
				}
			}

			flag := &flagdef.InternalFlag{
				Metadata:    &meta,
				Variations:  &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
				Rules:       &rules,
				DefaultRule: &flagdef.Rule{VariationResult: new("off")},
			}
			require.NoError(t, flag.IsValid(svc))

			for i := range rules {
				ctx := ffcontext.NewEvaluationContextBuilder("user-" + strconv.Itoa(i)).Build()
				_, res := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

				want := keyedMetadata(tt.keys)
				want[ruleNameKey] = "rule-" + strconv.Itoa(i)
				assert.Equal(t, want, res.Metadata)
				assert.Equal(t, tt.wantShared, res.MetadataShared)
			}
		})
	}
}

// An answer of a flag whose metadata holds an object or a list says that its map still holds them (a library client
// deep copies it), and an answer with a map of its own or a map that the flag shares does not.
func TestInternalFlag_AnswerSaysWhenItHoldsTheContainersOfTheFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		meta        map[string]any
		name        string
		wantAliased bool
		wantShared  bool
	}{
		{name: "flat", meta: map[string]any{teamPlan: "a"}, wantShared: true},
		{
			name: "object in the metadata", meta: map[string]any{teamPlan: "a", "obj": map[string]any{"x": 1}},
			wantAliased: true,
		},
		{name: "list", meta: map[string]any{tagsName: []any{"x"}}, wantAliased: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := outcomeFlag(tt.meta, false)
			require.NoError(t, flag.IsValid(svc))

			ctx := ffcontext.NewEvaluationContextBuilder(namedUser).Build()
			_, res := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			assert.Equal(t, tt.wantAliased, res.MetadataAliased)
			assert.Equal(t, tt.wantShared, res.MetadataShared)

			owned := res.OwnedMetadata()
			assert.Equal(t, res.Metadata, owned)

			if tt.wantAliased || tt.wantShared {
				owned["added"] = true

				assert.NotContains(t, res.Metadata, "added")
			}

			if obj, ok := owned["obj"].(map[string]any); ok {
				obj["x"] = changedName

				flagObj, isMap := tt.meta["obj"].(map[string]any)
				require.True(t, isMap)
				assert.Equal(t, 1, flagObj["x"], "the object of the flag is not the caller's")
			}
		})
	}
}

// The comparison of two flags (cmp.Equal, as the notifier does it on a reload) sees a change of the metadata, and
// never reports a change that only the derived data has: the shared metadata of the answers is left out.
func TestInternalFlag_EqualSeesTheMetadataNotTheDerivedData(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	validated := outcomeFlag(map[string]any{teamPlan: "a"}, false)
	require.NoError(t, validated.IsValid(svc))

	plain := outcomeFlag(map[string]any{teamPlan: "a"}, false)
	otherMeta := outcomeFlag(map[string]any{teamPlan: "b"}, false)
	require.NoError(t, otherMeta.IsValid(svc))

	moreKeys := outcomeFlag(map[string]any{teamPlan: "a", "extra": 1}, false)
	require.NoError(t, moreKeys.IsValid(svc))

	assert.True(t, validated.Equal(plain), "validated or not")
	assert.True(t, cmp.Equal(flagdef.Flag(validated), flagdef.Flag(plain)))
	assert.False(t, validated.Equal(otherMeta), "one value of the metadata differs")
	assert.False(t, cmp.Equal(flagdef.Flag(validated), flagdef.Flag(otherMeta)))
	assert.False(t, cmp.Equal(flagdef.Flag(validated), flagdef.Flag(moreKeys)), "one more key")
	assert.False(t, cmp.Equal(flagdef.Flag(plain), flagdef.Flag(moreKeys)), "neither validated")
}
