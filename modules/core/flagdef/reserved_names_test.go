package flagdef_test

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	targetingKeyAttr = "targetingKey"
	anonymousAttr    = "anonymous"
	customKey        = "custom-key"
	customValue      = "custom"
	yesValue         = "yes"
)

// A custom attribute that is named like a name that the queries reserve ("key", "targetingKey", "anonymous") never
// replaces it: the queries read the targeting key of the context under "key" and "targetingKey", and its anonymous
// status (false for an attribute that is not a bool) under "anonymous", on every route that a request takes to the
// rules: the context as it is, and the prepared context of a bulk request; nikunjy queries and JSONLogic.
func TestInternalFlag_CustomAttributesNamedLikeReservedNames(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	const targeting = "targeting-key"

	tests := []struct {
		custom map[string]any
		name   string
		query  string
		want   bool
	}{
		{
			name: "key is the targeting key, not the custom key", custom: map[string]any{keyAttr: customKey},
			query: `key eq "` + targeting + `"`, want: true,
		},
		{
			name: "the custom key is not read as key", custom: map[string]any{keyAttr: customKey},
			query: `key eq "` + customKey + `"`,
		},
		{
			name:   "targetingKey is the targeting key, not the custom one",
			custom: map[string]any{targetingKeyAttr: customValue},
			query:  `targetingKey eq "` + targeting + `"`,
			want:   true,
		},
		{
			name: "the custom targetingKey is not read", custom: map[string]any{targetingKeyAttr: customValue},
			query: `targetingKey eq "` + customValue + `"`,
		},
		{
			name: "key of another type than a string", custom: map[string]any{keyAttr: 5},
			query: `key eq "` + targeting + `"`, want: true,
		},
		{
			name: "anonymous that is not a bool is false", custom: map[string]any{anonymousAttr: yesValue},
			query: `anonymous eq false`, want: true,
		},
		{
			name: "anonymous that is not a bool is not the string", custom: map[string]any{anonymousAttr: yesValue},
			query: `anonymous eq "` + yesValue + `"`,
		},
		{
			name: "anonymous that is true", custom: map[string]any{anonymousAttr: true},
			query: `anonymous eq true`, want: true,
		},
		{
			name: "JSONLogic key", custom: map[string]any{keyAttr: customKey},
			query: `{"==": [{"var": "key"}, "` + targeting + `"]}`, want: true,
		},
		{
			name: "JSONLogic targetingKey", custom: map[string]any{targetingKeyAttr: customValue},
			query: `{"==": [{"var": "targetingKey"}, "` + targeting + `"]}`, want: true,
		},
		{
			name: "JSONLogic anonymous", custom: map[string]any{anonymousAttr: yesValue},
			query: `{"==": [{"var": "anonymous"}, false]}`, want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := queryFlag(t, svc, tt.query)

			contexts := map[string]func() ffcontext.Context{
				"context": func() ffcontext.Context {
					return ffcontext.AdoptEvaluationContext(targeting, cloneAttributes(tt.custom))
				},
				"prepared context": func() ffcontext.Context {
					return flagdef.PrepareContext(
						ffcontext.AdoptEvaluationContext(targeting, cloneAttributes(tt.custom)),
						nil,
					)
				},
			}

			for route, build := range contexts {
				value, _ := flag.Value("f", build(), flagdef.Context{Service: svc})
				assert.Equal(t, tt.want, value, route)
			}
		})
	}
}

func cloneAttributes(in map[string]any) map[string]any {
	return maps.Clone(in)
}
