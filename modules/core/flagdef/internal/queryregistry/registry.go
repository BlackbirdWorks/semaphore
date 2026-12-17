// Package queryregistry interns the resolved form of the query texts that rules use, for as long as some rule holds
// it.
package queryregistry

import (
	"runtime"
	"sync"
	"weak"
)

// Registry interns values of type V by query text. It holds each value weakly: a value lives as long as something
// else (a rule) points to it, and its entry is removed once the garbage collector has collected it, so there is no
// count of references to keep. The values must be immutable once Intern has returned them (or safe for concurrent
// use). The zero Registry is ready to use.
type Registry[V any] struct {
	entries map[string]weak.Pointer[V]
	mu      sync.RWMutex
}

// Load returns the live value of a query text.
func (r *Registry[V]) Load(raw string) (*V, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	v := r.entries[raw].Value()

	return v, v != nil
}

// Intern returns the live value of the query text, or stores built and returns it. built is made by the caller before
// the call, so that a slow build does not hold the registry: when two callers build the same text at once, one value
// is kept and both callers use it.
func (r *Registry[V]) Intern(raw string, built *V) *V {
	r.mu.Lock()
	defer r.mu.Unlock()

	if v := r.entries[raw].Value(); v != nil {
		return v
	}

	if r.entries == nil {
		r.entries = map[string]weak.Pointer[V]{}
	}

	r.entries[raw] = weak.Make(built)
	runtime.AddCleanup(built, r.drop, raw)

	return built
}

// drop removes the entry of a text whose value was collected. An entry that holds a live value again (the text was
// interned anew before this cleanup ran, or after a Reset) stays.
func (r *Registry[V]) drop(raw string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if wp, ok := r.entries[raw]; ok && wp.Value() == nil {
		delete(r.entries, raw)
	}
}

// Reset forgets every entry. The values that rules hold stay valid.
func (r *Registry[V]) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	clear(r.entries)
}

// Len is the number of entries, which includes the ones whose value was collected and whose cleanup has not run yet.
func (r *Registry[V]) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return len(r.entries)
}

// Count is the number of live values for which keep is true.
func (r *Registry[V]) Count(keep func(*V) bool) int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	count := 0

	for _, wp := range r.entries {
		if v := wp.Value(); v != nil && keep(v) {
			count++
		}
	}

	return count
}
