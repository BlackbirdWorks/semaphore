package ffcontext_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	attributesKey      = "attributes"
	randomTargetingKey = "random-targeting-key"
	anonymousAttribute = "anonymous"
)

type contextWant struct {
	wantCustom    map[string]any
	wantKey       string
	wantAnonymous bool
}

func assertContext(t *testing.T, want contextWant, got ffcontext.EvaluationContext) {
	t.Helper()

	assert.Equal(t, want.wantKey, got.GetKey())
	assert.Equal(t, want.wantCustom, got.GetCustom())
	assert.Equal(t, want.wantAnonymous, got.IsAnonymous())
}

func TestNewEvaluationContextBuilder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build func() ffcontext.EvaluationContext
		name  string
		want  contextWant
	}{
		{
			name: "only targeting key",
			build: func() ffcontext.EvaluationContext {
				return ffcontext.NewEvaluationContextBuilder(randomTargetingKey).Build()
			},
			want: contextWant{wantKey: randomTargetingKey, wantCustom: map[string]any{}},
		},
		{
			name: "custom attribute",
			build: func() ffcontext.EvaluationContext {
				return ffcontext.NewEvaluationContextBuilder(randomTargetingKey).
					AddCustom(fixtures.PlaceholderTest, attributesKey).
					Build()
			},
			want: contextWant{
				wantKey:    randomTargetingKey,
				wantCustom: map[string]any{fixtures.PlaceholderTest: attributesKey},
			},
		},
		{
			name: "anonymous and custom attribute",
			build: func() ffcontext.EvaluationContext {
				return ffcontext.NewEvaluationContextBuilder(randomTargetingKey).
					AddCustom(anonymousAttribute, true).
					AddCustom(fixtures.PlaceholderTest, attributesKey).
					Build()
			},
			want: contextWant{
				wantKey:       randomTargetingKey,
				wantAnonymous: true,
				wantCustom: map[string]any{
					fixtures.PlaceholderTest: attributesKey,
					anonymousAttribute:       true,
				},
			},
		},
		{
			name: "sized builder",
			build: func() ffcontext.EvaluationContext {
				return ffcontext.NewSizedEvaluationContextBuilder(randomTargetingKey, 2).
					AddCustom(fixtures.PlaceholderTest, attributesKey).
					AddCustom(anonymousAttribute, true).
					Build()
			},
			want: contextWant{
				wantKey:       randomTargetingKey,
				wantAnonymous: true,
				wantCustom: map[string]any{
					fixtures.PlaceholderTest: attributesKey,
					anonymousAttribute:       true,
				},
			},
		},
		{
			name: "sized builder with a negative size",
			build: func() ffcontext.EvaluationContext {
				return ffcontext.NewSizedEvaluationContextBuilder(randomTargetingKey, -1).Build()
			},
			want: contextWant{wantKey: randomTargetingKey, wantCustom: map[string]any{}},
		},
		{
			name: "empty key with custom attributes and anonymous attribute",
			build: func() ffcontext.EvaluationContext {
				return ffcontext.NewEvaluationContextBuilder("").
					AddCustom("role", "admin").
					AddCustom(anonymousAttribute, true).
					Build()
			},
			want: contextWant{
				wantAnonymous: true,
				wantCustom:    map[string]any{"role": "admin", anonymousAttribute: true},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertContext(t, tt.want, tt.build())
		})
	}
}

func TestNewEvaluationContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
		want contextWant
	}{
		{
			name: "with key",
			key:  randomTargetingKey,
			want: contextWant{wantKey: randomTargetingKey, wantCustom: map[string]any{}},
		},
		{name: "without key", key: "", want: contextWant{wantCustom: map[string]any{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertContext(t, tt.want, ffcontext.NewEvaluationContext(tt.key))
		})
	}
}

func TestAdoptEvaluationContext(t *testing.T) {
	t.Parallel()

	adopted := map[string]any{"plan": "pro"}

	tests := []struct {
		attributes map[string]any
		wantCustom map[string]any
		name       string
		key        string
	}{
		{name: "the map is the attributes", key: randomTargetingKey, attributes: adopted, wantCustom: adopted},
		{name: "a nil map is empty", key: "k", attributes: nil, wantCustom: map[string]any{}},
		{name: "no key", key: "", attributes: map[string]any{}, wantCustom: map[string]any{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := ffcontext.AdoptEvaluationContext(tt.key, tt.attributes)

			assert.Equal(t, tt.key, got.GetKey())
			assert.Equal(t, tt.wantCustom, got.GetCustom())
			assert.False(t, got.IsAnonymous())
		})
	}

	// nothing is copied: the context reads the map where it is
	adopted["later"] = 1
	got := ffcontext.AdoptEvaluationContext("k", adopted)
	assert.Equal(t, 1, got.GetCustom()["later"])
}
