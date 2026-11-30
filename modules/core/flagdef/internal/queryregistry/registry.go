// Package queryregistry holds the compiled form of the queries of the rules that were validated, for as long as the
// rule lists that were validated with them live.
package queryregistry

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// Registry holds the compiled form (V) of the queries of the validated rules that need one, so that the first
// evaluation after a load compiles nothing. An entry lives as long as a rule list that it was validated with: when a
// reload drops the flags, the lists become unreachable, and a query that no remaining list uses is removed. The zero
// Registry is ready to use.
type Registry[V any] struct {
	refs    map[string]int
	entries sync.Map // map[string]*V
	// epoch counts the resets: the cleanup of a list that was retained before a reset must not remove what was
	// retained after it.
	epoch atomic.Uint64
	mu    sync.Mutex
}

// Load returns the compiled form of a retained query text.
func (r *Registry[V]) Load(raw string) (*V, bool) {
	v, ok := r.entries.Load(raw)
	if !ok {
		return nil, false
	}

	typed, ok := v.(*V)
	if !ok {
		return nil, false
	}

	return typed, true
}

// Retain compiles the queries of the rules that need it and keeps them until rules is garbage collected. query
// returns the text of the query of a rule, false for a rule that is left out (disabled, no query, or a query that
// cannot need a compiled form). compile returns the compiled form of a text, false to leave the query out. A query
// that several rules or rule lists share is kept until all of them are collected.
func Retain[R, V any](
	r *Registry[V],
	rules *[]R,
	query func(*R) (string, bool),
	compile func(raw string) (*V, bool),
) {
	if rules == nil {
		return
	}

	epoch := r.epoch.Load()

	var raws []string

	for i := range *rules {
		raw, ok := query(&(*rules)[i])
		if !ok {
			continue
		}

		compiled, keep := compile(raw)
		if !keep {
			continue
		}

		if r.add(epoch, raw, compiled) {
			raws = append(raws, raw)
		}
	}

	if len(raws) > 0 {
		runtime.AddCleanup(rules, func(texts []string) { r.release(epoch, texts) }, raws)
	}
}

// add references the query text and stores its compiled form, unless a reset ran since epoch: what is stored after a
// reset must be released by a cleanup of the epoch after it, and this list has none. It reports whether the text is
// referenced.
func (r *Registry[V]) add(epoch uint64, raw string, compiled *V) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.epoch.Load() != epoch {
		return false
	}

	if r.refs == nil {
		r.refs = map[string]int{}
	}

	r.refs[raw]++
	r.entries.LoadOrStore(raw, compiled)

	return true
}

// release drops one reference to each query, and the entry of a query that nothing references any more.
func (r *Registry[V]) release(epoch uint64, raws []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.epoch.Load() != epoch {
		return
	}

	for _, raw := range raws {
		r.refs[raw]--
		if r.refs[raw] <= 0 {
			delete(r.refs, raw)
			r.entries.Delete(raw)
		}
	}
}

// Reset drops everything.
func (r *Registry[V]) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.epoch.Add(1)
	clear(r.refs)
	r.entries.Clear()
}

// Len is the number of query texts that the registry holds.
func (r *Registry[V]) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return len(r.refs)
}
