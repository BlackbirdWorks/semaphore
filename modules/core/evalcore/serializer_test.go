package evalcore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestUserToMap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		u    ffcontext.Context
		want map[string]any
		name string
	}{
		{
			name: "complete user",
			u: ffcontext.NewEvaluationContextBuilder(fixtures.MetadataKey).
				AddCustom(fixtures.Anonymous, false).
				AddCustom("email", "contact@gofeatureflag.org").
				Build(),
			want: map[string]any{
				fixtures.MetadataKey: fixtures.MetadataKey,
				fixtures.Anonymous:   false,
				"email":              "contact@gofeatureflag.org",
				"targetingKey":       fixtures.MetadataKey,
			},
		},
		{
			name: "anonymous user",
			u: ffcontext.NewEvaluationContextBuilder(fixtures.MetadataKey).
				AddCustom(fixtures.Anonymous, true).
				Build(),
			want: map[string]any{
				fixtures.MetadataKey: fixtures.MetadataKey,
				fixtures.Anonymous:   true,
				"targetingKey":       fixtures.MetadataKey,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, evalcore.ContextToMap(tt.u))
		})
	}
}

// targetingKeyEntry is the entry of the map that holds the targeting key.
const targetingKeyEntry = "targetingKey"

// ContextToMapWithKey is ContextToMapInto with the targeting key already boxed: the map is the same, and both key
// entries hold the box that was given (the one box, not a copy of it).
func TestContextToMapWithKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		u    ffcontext.Context
		want map[string]any
		name string
	}{
		{
			name: "a user with attributes",
			u: ffcontext.NewEvaluationContextBuilder(fixtures.MetadataKey).
				AddCustom(fixtures.Anonymous, false).
				AddCustom("email", "contact@gofeatureflag.org").
				Build(),
			want: map[string]any{
				fixtures.MetadataKey: fixtures.MetadataKey,
				fixtures.Anonymous:   false,
				"email":              "contact@gofeatureflag.org",
				targetingKeyEntry:    fixtures.MetadataKey,
			},
		},
		{
			name: "an anonymous user",
			u: ffcontext.NewEvaluationContextBuilder(fixtures.MetadataKey).
				AddCustom(fixtures.Anonymous, true).
				Build(),
			want: map[string]any{
				fixtures.MetadataKey: fixtures.MetadataKey,
				fixtures.Anonymous:   true,
				targetingKeyEntry:    fixtures.MetadataKey,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			boxed := any(tt.u.GetKey())
			got := evalcore.ContextToMapWithKey(map[string]any{}, tt.u, boxed)

			assert.Equal(t, tt.want, got)
			assert.Equal(t, evalcore.ContextToMap(tt.u), got, "the same map as without the box")
		})
	}
}
