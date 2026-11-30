package segment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// atomicProvider is a provider that reports whether it answers existence and membership from one read.
type atomicProvider struct {
	segment.Provider

	atomic bool
}

func (p atomicProvider) AtomicExistence() bool { return p.atomic }

type plainProvider struct{ segment.NoCapabilities }

func (plainProvider) Contains(context.Context, []segment.Lookup) error { return nil }

func TestHasAtomicExistence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		provider segment.Provider
		name     string
		want     bool
	}{
		{name: "a nil provider", provider: nil},
		{name: "a provider that does not implement the interface", provider: plainProvider{}},
		{name: "a provider that reports false", provider: atomicProvider{Provider: plainProvider{}}},
		{
			name:     "a provider that reports true",
			provider: atomicProvider{Provider: plainProvider{}, atomic: true},
			want:     true,
		},
		{name: "the memory provider has no store to be inconsistent about", provider: segment.NewMemoryProvider(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, segment.HasAtomicExistence(tt.provider))
		})
	}
}

// Capabilities states the behaviour of the fake.
func (p atomicProvider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Atomic: p}
}

// A provider states its optional behaviour in Capabilities: the default states none, and the memory providers have
// none.
func TestCapabilities_DefaultsStateNone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		provider segment.Provider
		name     string
	}{
		{name: "the default", provider: plainProvider{}},
		{name: "the memory provider", provider: segment.NewMemoryProvider(nil)},
		{name: "the memory source", provider: segment.NewMemorySource(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, segment.Capabilities{}, tt.provider.Capabilities())
		})
	}
}
