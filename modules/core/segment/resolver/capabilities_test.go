package resolver_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// The resolver states that it starts, stops, reports on and checks the existence of its store, whatever the store
// has: what it does with a store that has not is the behaviour of the resolver itself.
func TestResolver_Capabilities(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store      func() segment.Provider
		name       string
		wantHealth segment.Health
		wantAtomic bool
		wantInit   bool
	}{
		{
			name:       "a plain store",
			store:      func() segment.Provider { return plainStore{} },
			wantHealth: segment.Health{Ready: true},
		},
		{
			name:       "a store with a lifecycle",
			store:      func() segment.Provider { return &lifecycleStore{fakeStore: betaStore()} },
			wantHealth: segment.Health{Ready: true},
			wantInit:   true,
		},
		{
			name:       "a store that does an atomic check",
			store:      func() segment.Provider { return atomicStore{atomic: true} },
			wantHealth: segment.Health{Ready: true},
			wantAtomic: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			res := newResolver(t, tt.store(), nil)
			caps := res.Capabilities()

			require.NotNil(t, caps.Initializer)
			require.NotNil(t, caps.Shutdowner)
			require.NotNil(t, caps.Existencer)
			require.NotNil(t, caps.Health)
			require.NotNil(t, caps.Atomic)
			assert.Nil(t, caps.Stale)
			assert.False(t, caps.AnswersFromMemory)
			assert.Equal(t, tt.wantHealth, caps.Health.Health())
			assert.Equal(t, tt.wantAtomic, caps.Atomic.AtomicExistence())

			_, err := caps.Existencer.Exists(context.Background(), []string{"s"})
			assert.Equal(t, !tt.wantInit, err != nil, "only a store that has an existence check answers")
			require.NoError(t, caps.Initializer.Init(context.Background()))
		})
	}
}
