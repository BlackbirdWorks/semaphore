package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// hostileValue is a value of about a million nodes sharing twenty levels of slices.
func hostileValue() any {
	var node any

	for range 20 {
		node = []any{node, node}
	}

	return node
}

// A custom attribute named like a reserved one is replaced by the real value: the rules read the targeting key and
// the anonymous status, whatever the custom attribute holds.
func TestPreparedContext_JSONLogicReservedNamesAreNotCustom(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	rules := []flagdef.Rule{
		{Query: new(`{"==": [{"var": "key"}, "user-a"]}`), VariationResult: new("on"), Name: new("key")},
		{Query: new(`{"==": [{"var": "targetingKey"}, "user-a"]}`), VariationResult: new("on"), Name: new("tk")},
		{Query: new(`{"==": [{"var": "anonymous"}, false]}`), VariationResult: new("on"), Name: new("anon")},
	}

	tests := []struct {
		custom any
		name   string
	}{
		{name: "text value", custom: "someone-else"},
		{name: "integer value", custom: 7},
		{name: "true value", custom: true},
		{name: "null value", custom: nil},
		{name: "array value", custom: []any{1, "a"}},
		{name: "object value", custom: map[string]any{"a": 1}},
		{name: "deeply shared value", custom: hostileValue()},
	}

	reservedNames := []string{
		evalcore.KeyAttribute, evalcore.TargetingKeyAttribute, evalcore.AnonymousAttribute,
	}

	for _, tt := range tests {
		for _, reserved := range reservedNames {
			t.Run(tt.name+"/"+reserved, func(t *testing.T) {
				t.Parallel()

				for i := range rules {
					if reserved == evalcore.AnonymousAttribute && i == len(rules)-1 {
						// a custom "anonymous" is the anonymous status of the context itself
						continue
					}

					flg := &flagdef.InternalFlag{
						Variations:  &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
						Rules:       &[]flagdef.Rule{rules[i]},
						DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
					}
					require.NoError(t, flg.IsValid(svc))

					prepared := flagdef.PrepareContext(
						ffcontext.NewEvaluationContextBuilder("user-a").AddCustom(reserved, tt.custom).Build(), nil)
					assert.True(t, value(flg, prepared, flagdef.Context{Service: svc}))
				}
			})
		}
	}
}

func BenchmarkRequestContext_JSONLogicReservedCustom(b *testing.B) {
	svc := flagdef.NewService()
	b.Cleanup(svc.Close)

	flg := &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
		Rules:       &[]flagdef.Rule{{Query: new(`{"==": [{"var": "key"}, "user-a"]}`), VariationResult: new("on")}},
		DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
	}
	require.NoError(b, flg.IsValid(svc))

	request := ffcontext.NewEvaluationContextBuilder("user-a").AddCustom("key", hostileValue()).Build()
	flagCtx := flagdef.Context{Service: svc}

	b.ReportAllocs()

	for b.Loop() {
		_, _ = flg.Value("flag", flagdef.PrepareContext(request, nil), flagCtx)
	}
}
