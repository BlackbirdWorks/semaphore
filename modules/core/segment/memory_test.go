package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

func TestMemberSetBuilder(t *testing.T) {
	t.Parallel()

	var builder segment.MemberSetBuilder

	empty := builder.Build()
	assert.Equal(t, 0, empty.Len(), "an unused builder builds an empty set")

	assert.True(t, builder.Add("a"))
	assert.True(t, builder.Add("b"))
	assert.False(t, builder.Add("a"), "a duplicate is not new")
	assert.Equal(t, 2, builder.Len())

	set := builder.Build()
	assert.Equal(t, 2, set.Len())
	assert.True(t, set.Contains("b"))
	assert.Equal(t, 0, builder.Len(), "Build resets the builder")
	assert.ElementsMatch(t, []string{"a", "b"}, collectSeq(set.All()))

	for range set.All() {
		break // an early stop is honoured
	}
}

func TestNewMemberSetBuilder(t *testing.T) {
	t.Parallel()

	for _, size := range []int{-1, 0, 3} {
		builder := segment.NewMemberSetBuilder(size)

		assert.True(t, builder.Add("a"))
		assert.False(t, builder.Add("a"))
		assert.Equal(t, 1, builder.Build().Len(), "size %d is room, not a limit", size)
	}
}

func collectSeq(seq func(func(string) bool)) []string {
	var out []string

	seq(func(id string) bool {
		out = append(out, id)

		return true
	})

	return out
}

// A provider states each optional behaviour whose method it has: a type that has Exists reports the Existencer.
func TestMemoryProvidersStateTheirCapabilities(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(nil)

	tests := []struct {
		provider segment.Provider
		want     segment.Capabilities
		name     string
	}{
		{name: "memory source", provider: source, want: segment.Capabilities{Existencer: source}},
		{name: "memory provider", provider: segment.NewMemoryProvider(nil), want: segment.Capabilities{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.provider.Capabilities())

			if tt.want.Existencer != nil {
				assert.Same(t, tt.provider, tt.provider.Capabilities().Existencer)
			}
		})
	}
}

func TestMemberSetEqual(t *testing.T) {
	t.Parallel()

	tests := []struct {
		a, b *segment.MemberSet
		name string
		want bool
	}{
		{
			name: "the same set", want: true,
			a: segment.NewMemberSet([]string{"a", "b"}), b: segment.NewMemberSet([]string{"b", "a"}),
		},
		{name: "two nil sets", a: nil, b: nil, want: true},
		{name: "nil and empty", a: nil, b: segment.NewMemberSet(nil), want: true},
		{name: "empty and nil", a: segment.NewMemberSet(nil), b: nil, want: true},
		{
			name: "different size",
			a:    segment.NewMemberSet([]string{"a"}), b: segment.NewMemberSet([]string{"a", "b"}),
		},
		{name: "nil and not empty", a: nil, b: segment.NewMemberSet([]string{"a"})},
		{
			name: "same size, another member",
			a:    segment.NewMemberSet([]string{"a", "b"}), b: segment.NewMemberSet([]string{"a", "c"}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.a.Equal(tt.b))
			assert.Equal(t, tt.want, tt.b.Equal(tt.a), "Equal is symmetric")
		})
	}
}
