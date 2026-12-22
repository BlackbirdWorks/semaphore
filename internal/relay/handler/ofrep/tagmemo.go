package ofrep

import (
	"sync"
)

const (
	// DefaultBulkTagMemo is the number of answers whose tag a controller remembers (see [WithBulkTagMemo]).
	DefaultBulkTagMemo = 8192
	// tagMemoShards splits large memos to avoid a single process-wide lock under concurrent bulk evaluations.
	tagMemoShards = 64
)

// tagMemo remembers the tag of the last answers of the bulk evaluation, by the hash of everything that decides their
// body. It holds a fixed number of entries: when it is full the oldest entry goes. An entry is a 128-bit key and a
// tag of a few dozen bytes, and the key does not give back the context, the flags or the API key it was made of. Its
// methods are safe for concurrent use; a nil memo remembers nothing.
type tagMemo struct {
	shards []tagMemoShard
	seed   tagSeed
	mask   uint64
}

type tagMemoShard struct {
	tags  map[tagHash]string
	order []tagHash
	next  int
	mu    sync.RWMutex
}

// newTagMemo returns a memo of size entries, nil (no memo) for a size that is not positive.
func newTagMemo(size int) *tagMemo {
	if size <= 0 {
		return nil
	}

	count := 1
	if size >= tagMemoShards {
		count = tagMemoShards
	}

	base := size / count
	extra := size % count
	shards := make([]tagMemoShard, count)

	for i := range shards {
		capacity := base
		if i < extra {
			capacity++
		}

		shards[i] = tagMemoShard{
			tags:  make(map[tagHash]string, capacity),
			order: make([]tagHash, 0, capacity),
		}
	}

	return &tagMemo{shards: shards, seed: newTagSeed(), mask: uint64(count - 1)}
}

func (m *tagMemo) shard(key tagHash) *tagMemoShard {
	return &m.shards[key.lo&m.mask]
}

// get returns the tag remembered for the key.
func (m *tagMemo) get(key tagHash) (string, bool) {
	if m == nil {
		return "", false
	}

	shard := m.shard(key)

	shard.mu.RLock()
	defer shard.mu.RUnlock()

	tag, found := shard.tags[key]

	return tag, found
}

// put remembers the tag of the answer of the key; it replaces the tag that the key had.
func (m *tagMemo) put(key tagHash, tag string) {
	if m == nil {
		return
	}

	shard := m.shard(key)
	shard.mu.RLock()
	held, found := shard.tags[key]
	shard.mu.RUnlock()

	if found && held == tag {
		return
	}

	shard.mu.Lock()
	defer shard.mu.Unlock()

	if _, found = shard.tags[key]; found {
		shard.tags[key] = tag

		return
	}

	if len(shard.order) < cap(shard.order) {
		shard.order = append(shard.order, key)
	} else {
		delete(shard.tags, shard.order[shard.next])
		shard.order[shard.next] = key
		shard.next = (shard.next + 1) % len(shard.order)
	}

	shard.tags[key] = tag
}
