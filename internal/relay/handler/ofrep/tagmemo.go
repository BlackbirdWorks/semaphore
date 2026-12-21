package ofrep

import (
	"sync"
)

// DefaultBulkTagMemo is the number of answers whose tag a controller remembers (see [WithBulkTagMemo]).
const DefaultBulkTagMemo = 8192

// tagMemo remembers the tag of the last answers of the bulk evaluation, by the hash of everything that decides their
// body. It holds a fixed number of entries: when it is full the oldest entry goes. An entry is a 128-bit key and a
// tag of a few dozen bytes, and the key does not give back the context, the flags or the API key it was made of. Its
// methods are safe for concurrent use; a nil memo remembers nothing.
type tagMemo struct {
	tags  map[tagHash]string
	order []tagHash
	seed  tagSeed
	next  int
	mu    sync.RWMutex
}

// newTagMemo returns a memo of size entries, nil (no memo) for a size that is not positive.
func newTagMemo(size int) *tagMemo {
	if size <= 0 {
		return nil
	}

	return &tagMemo{tags: make(map[tagHash]string, size), order: make([]tagHash, 0, size), seed: newTagSeed()}
}

// get returns the tag remembered for the key.
func (m *tagMemo) get(key tagHash) (string, bool) {
	if m == nil {
		return "", false
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	tag, found := m.tags[key]

	return tag, found
}

// put remembers the tag of the answer of the key; it replaces the tag that the key had.
func (m *tagMemo) put(key tagHash, tag string) {
	if m == nil {
		return
	}

	m.mu.RLock()
	held, found := m.tags[key]
	m.mu.RUnlock()

	if found && held == tag {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, found = m.tags[key]; found {
		m.tags[key] = tag

		return
	}

	if len(m.order) < cap(m.order) {
		m.order = append(m.order, key)
	} else {
		delete(m.tags, m.order[m.next])
		m.order[m.next] = key
		m.next = (m.next + 1) % len(m.order)
	}

	m.tags[key] = tag
}
