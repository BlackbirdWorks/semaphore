package resolver_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// atomicStore is a store that reports its atomic existence check.
type atomicStore struct{ atomic bool }

func (atomicStore) Contains(context.Context, []segment.Lookup) error { return nil }

func (s atomicStore) AtomicExistence() bool { return s.atomic }

// plainStore is a store that does not implement the interface.
type plainStore struct{ segment.NoCapabilities }

func (plainStore) Contains(context.Context, []segment.Lookup) error { return nil }

func TestResolverAtomicExistence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		inner segment.Provider
		name  string
		want  bool
	}{
		{name: "a store that does it", inner: atomicStore{atomic: true}, want: true},
		{name: "a store that reports false", inner: atomicStore{}},
		{name: "a store that has no such interface falls back to the non-atomic behaviour", inner: plainStore{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			res, err := resolver.New(tt.inner, nil)
			require.NoError(t, err)

			assert.Equal(t, tt.want, res.AtomicExistence())
			assert.Equal(t, tt.want, segment.HasAtomicExistence(res))
		})
	}
}

// Capabilities states the behaviour of the fake.
func (x atomicStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Atomic: x}
}
