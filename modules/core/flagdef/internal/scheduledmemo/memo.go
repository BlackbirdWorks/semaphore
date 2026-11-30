// Package scheduledmemo memoizes the flags that a scheduled rollout builds.
package scheduledmemo

import (
	"runtime"
	"sync"
	"sync/atomic"
	"weak"
)

// Memo memoizes, for each flag with a scheduled rollout, the flag obtained by applying the n first due steps
// (n = 0 .. number of steps), because that is all the result depends on. Building it needs a deep copy of the flag,
// which is far more expensive than the evaluation.
//
// A flag is identified by the identity of its steps (shared by the copies of the flag struct), through a weak
// pointer: the entry does not keep the flag alive and is removed when the steps are garbage collected, so a reloaded
// configuration does not leak. The memoized flags are read-only. The steps of a flag must not be modified once it is
// evaluated. S is the type of a step and F the type of the flag that is built. The zero Memo is ready to use.
type Memo[S, F any] struct {
	entries sync.Map // weak.Pointer[[]S] -> *entry[F]
}

type entry[F any] struct {
	byCount []atomic.Pointer[F]
}

// Get returns the flag built for the number of due steps of the flag whose steps are steps. It calls build when the
// flag is not memoized yet; an error of build is returned and not memoized. Two concurrent first calls may both
// build the flag, and then each caller gets a flag that is equal to the other one.
func (m *Memo[S, F]) Get(steps *[]S, due int, build func() (*F, error)) (*F, error) {
	key := weak.Make(steps)

	rawEntry, ok := m.entries.Load(key)
	if !ok {
		fresh := &entry[F]{byCount: make([]atomic.Pointer[F], len(*steps)+1)}

		var loaded bool

		rawEntry, loaded = m.entries.LoadOrStore(key, fresh)
		if !loaded {
			runtime.AddCleanup(steps, func(k weak.Pointer[[]S]) { m.entries.Delete(k) }, key)
		}
	}

	found, ok := rawEntry.(*entry[F])
	if !ok || due >= len(found.byCount) { // the steps changed after the entry was created
		return build()
	}

	if cached := found.byCount[due].Load(); cached != nil {
		return cached, nil
	}

	built, err := build()
	if err != nil {
		return built, err
	}

	found.byCount[due].Store(built)

	return built, nil
}

// Clear forgets every memoized flag.
func (m *Memo[S, F]) Clear() {
	m.entries.Clear()
}

// Len is the number of flags that the memo holds an entry for. It counts the entries, so it is exact whatever runs
// beside it, and it takes time in proportion to their number: read it for a view of the memo, not on the evaluation
// path.
func (m *Memo[S, F]) Len() int {
	count := 0

	m.entries.Range(func(any, any) bool {
		count++

		return true
	})

	return count
}
