package queryregistry_test

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/queryregistry"
)

const (
	waitTimeout = 30 * time.Second
	waitTick    = 5 * time.Millisecond

	modelSteps   = 5000
	modelTexts   = 40
	workers      = 16
	workerRounds = 400
)

type resolved struct{ raw string }

// intern is how a caller uses the registry: look the text up, else build the value and intern it.
func intern(registry *queryregistry.Registry[resolved], raw string) *resolved {
	if v, ok := registry.Load(raw); ok {
		return v
	}

	return registry.Intern(raw, &resolved{raw: raw})
}

// collected runs the garbage collector until the registry holds want entries: the cleanups of the values that nothing
// holds have run by then.
func collected(t *testing.T, registry *queryregistry.Registry[resolved], want int) {
	t.Helper()

	require.Eventually(t, func() bool {
		runtime.GC()

		return registry.Len() == want
	}, waitTimeout, waitTick, "the registry must drop the values that nothing holds")
}

func TestRegistry_Intern(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		first    string
		second   string
		wantSame bool
	}{
		{name: "one text gives one value", first: "a", second: "a", wantSame: true},
		{name: "two texts give two values", first: "a", second: "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var registry queryregistry.Registry[resolved]

			first, second := intern(&registry, tt.first), intern(&registry, tt.second)

			assert.Equal(t, tt.wantSame, first == second)
			assert.Equal(t, tt.first, first.raw)
			assert.Equal(t, tt.second, second.raw)
			assert.Equal(t, 2-btoi(tt.wantSame), registry.Len())
			runtime.KeepAlive(first)
			runtime.KeepAlive(second)
			collected(t, &registry, 0)
		})
	}
}

// A value that two callers built at once is kept once: both get the first one.
func TestRegistry_Intern_BuiltTwice(t *testing.T) {
	t.Parallel()

	var registry queryregistry.Registry[resolved]

	first := registry.Intern("a", &resolved{raw: "a"})
	second := registry.Intern("a", &resolved{raw: "a"})

	assert.Same(t, first, second)
	assert.Equal(t, 1, registry.Len())
	runtime.KeepAlive(first)
}

func btoi(b bool) int {
	if b {
		return 1
	}

	return 0
}

func TestRegistry_Release(t *testing.T) {
	t.Parallel()

	var registry queryregistry.Registry[resolved]

	held := intern(&registry, "kept")
	_ = intern(&registry, "dropped")

	collected(t, &registry, 1)

	got, ok := registry.Load("kept")
	assert.True(t, ok)
	assert.Same(t, held, got)

	_, ok = registry.Load("dropped")
	assert.False(t, ok, "a value that nothing holds is gone")

	again := intern(&registry, "dropped")
	assert.Equal(t, "dropped", again.raw, "a text that was released is interned anew")
	assert.Equal(t, 2, registry.Len())

	assert.Equal(t, 1, registry.Count(func(v *resolved) bool { return v.raw == "kept" }))

	registry.Reset()
	assert.Zero(t, registry.Len())
	assert.Equal(t, "kept", held.raw, "a value that a rule holds stays valid after a reset")

	runtime.KeepAlive(held)
	runtime.KeepAlive(again)
}

// A text that a live holder has always resolves to the same value, and a text that nobody holds goes away, over
// thousands of seeded steps against a model of what is held.
func TestRegistry_Model(t *testing.T) {
	t.Parallel()

	var registry queryregistry.Registry[resolved]

	rng := rand.New(rand.NewPCG(7, 11))
	held := map[string]*resolved{}

	for step := range modelSteps {
		raw := fmt.Sprintf("query-%d", rng.IntN(modelTexts))

		switch rng.IntN(4) {
		case 0, 1: // intern
			got := intern(&registry, raw)
			if want, ok := held[raw]; ok {
				require.Same(t, want, got, "step %d: a held text resolves to its value", step)
			} else {
				held[raw] = got
			}

			require.Equal(t, raw, got.raw)
		case 2: // release
			delete(held, raw)
		default: // lookup
			got, ok := registry.Load(raw)
			if want, isHeld := held[raw]; isHeld {
				require.True(t, ok, "step %d: a held text is found", step)
				require.Same(t, want, got)
			} else if ok {
				require.Equal(t, raw, got.raw)
			}
		}

		if step%1000 == 999 {
			collected(t, &registry, len(held))

			for text, want := range held {
				got, ok := registry.Load(text)
				require.True(t, ok)
				require.Same(t, want, got)
			}
		}
	}

	runtime.KeepAlive(held)
}

// Sixteen goroutines intern, hold and release overlapping texts while the garbage collector runs: a held text keeps
// one value, and nothing is left once all of them let go.
func TestRegistry_Concurrent(t *testing.T) {
	t.Parallel()

	var (
		registry queryregistry.Registry[resolved]
		wg       sync.WaitGroup
	)

	for worker := range workers {
		wg.Go(func() { work(t, &registry, uint64(worker)) })
	}

	wg.Wait()
	collected(t, &registry, 0)
}

// work interns, holds and releases texts at random, and checks that a held text keeps its value.
func work(t *testing.T, registry *queryregistry.Registry[resolved], seed uint64) {
	t.Helper()

	rng := rand.New(rand.NewPCG(seed, 3))
	held := map[string]*resolved{}

	for round := range workerRounds {
		raw := fmt.Sprintf("query-%d", rng.IntN(modelTexts))
		want, isHeld := held[raw]

		switch rng.IntN(5) {
		case 0, 1:
			got := intern(registry, raw)
			if isHeld {
				assert.Same(t, want, got)
			}

			held[raw] = got
		case 2:
			delete(held, raw)
		case 3:
			if isHeld {
				got, found := registry.Load(raw)
				assert.True(t, found)
				assert.Same(t, want, got)
			}
		default:
			if round%20 == 0 {
				//nolint:revive // forces GC during concurrent churn to exercise weak-pointer eviction
				runtime.GC()
			}
		}
	}

	runtime.KeepAlive(held)
}
