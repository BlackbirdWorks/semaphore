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
					Anonymous(true).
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

func TestNewAnonymousEvaluationContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
		want contextWant
	}{
		{
			name: "with key",
			key:  randomTargetingKey,
			want: contextWant{
				wantKey:       randomTargetingKey,
				wantAnonymous: true,
				wantCustom:    map[string]any{anonymousAttribute: true},
			},
		},
		{
			name: "without key",
			key:  "",
			want: contextWant{wantAnonymous: true, wantCustom: map[string]any{anonymousAttribute: true}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertContext(t, tt.want, ffcontext.NewAnonymousEvaluationContext(tt.key))
		})
	}
}

func TestNewSizedEvaluationContextBuilder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		size int
	}{
		{name: "room for the attributes", size: 4},
		{name: "no room asked", size: 0},
		{name: "less room than attributes", size: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := ffcontext.NewSizedEvaluationContextBuilder(randomTargetingKey, tt.size).
				AddCustom("a", 1).AddCustom("b", "two").AddCustom("c", true).Build()

			assertContext(t, contextWant{
				wantKey:    randomTargetingKey,
				wantCustom: map[string]any{"a": 1, "b": "two", "c": true},
			}, got)
		})
	}
}
