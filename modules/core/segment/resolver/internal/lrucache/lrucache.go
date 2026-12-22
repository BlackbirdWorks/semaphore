// Package lrucache is the bounded, sharded LRU of the answers of one segment of the resolver, with a time to live for
// members and one for non members, and a version token that turns the entries of an older version into misses.
package lrucache

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// entry is one cached answer, in the list of its shard.
type entry struct {
	expires time.Time
	prev    *entry
	next    *entry
	key     string
	gen     uint64 // the generation of the segment version the answer was fetched under
	state   segment.State
}

// shard is one lock and one LRU list. head.next is the most recently used entry, tail.prev the least.
type shard struct {
	m          map[string]*entry
	head, tail entry
	mu         sync.Mutex
	max        int
}

// Cache is a bounded LRU of the answers of one segment, with a TTL for members and one for non members.
type Cache struct {
	version atomic.Pointer[string] // the current version token, nil until one is learned (for status)
	shards  []*shard
	// gen is the generation: bumped on every change of the token, so a token that comes back is new
	gen         atomic.Uint64
	entries     atomic.Int64 // exact entry count across shards, maintained under each shard lock
	seed        maphash.Seed
	ttl         time.Duration
	negativeTTL time.Duration
}

// Config is the size and the lifetimes of a cache.
type Config struct {
	// MaxEntries bounds the entries of the whole cache.
	MaxEntries int
	// Shards is the number of locks.
	Shards int
	// TTL is how long a Member is kept.
	TTL time.Duration
	// NegativeTTL is how long a NotMember is kept.
	NegativeTTL time.Duration
}

func newShard(maxEntries int) *shard {
	shd := &shard{m: make(map[string]*entry), max: maxEntries}
	shd.head.next, shd.tail.prev = &shd.tail, &shd.head

	return shd
}

func (ent *entry) unlink() {
	ent.prev.next, ent.next.prev = ent.next, ent.prev
}

func (shd *shard) pushFront(ent *entry) {
	ent.prev, ent.next = &shd.head, shd.head.next
	shd.head.next.prev = ent
	shd.head.next = ent
}

// New returns an empty cache. MaxEntries and Shards must be positive.
func New(cfg Config) *Cache {
	// at most MaxEntries shards, and the remainder goes to the first shards: the bound is exact
	count := min(cfg.Shards, cfg.MaxEntries)
	base, extra := cfg.MaxEntries/count, cfg.MaxEntries%count
	cch := &Cache{
		shards: make([]*shard, count), seed: maphash.MakeSeed(), ttl: cfg.TTL, negativeTTL: cfg.NegativeTTL,
	}

	for i := range cch.shards {
		size := base
		if i < extra {
			size++
		}

		cch.shards[i] = newShard(size)
	}

	return cch
}

// Current returns the version token, empty when none was learned. It does not allocate.
func (c *Cache) Current() string {
	if p := c.version.Load(); p != nil {
		return *p
	}

	return ""
}

// SetVersion starts a new generation when the token differs from the current one: the entries of every earlier
// generation become misses, without being touched, and age out of the LRU. A token that comes back is a new
// generation too, so its old entries never revive. It reports whether the token changed.
func (c *Cache) SetVersion(token string) bool {
	if c.Current() == token {
		return false
	}

	c.version.Store(&token)
	c.gen.Add(1)

	return true
}

// Get returns the cached answer of key at the instant now. It does not allocate.
func (c *Cache) Get(key string, now time.Time) (segment.State, bool) {
	shd := c.shardOf(key)

	cur := c.gen.Load()

	shd.mu.Lock()
	defer shd.mu.Unlock()

	ent := shd.m[key]
	if ent == nil {
		return segment.Unknown, false
	}

	if ent.gen != cur {
		return segment.Unknown, false // fetched under another version: a miss, the entry ages out
	}

	if !now.Before(ent.expires) {
		ent.unlink()
		delete(shd.m, key)
		c.entries.Add(-1)

		return segment.Unknown, false
	}

	ent.unlink()
	shd.pushFront(ent)

	return ent.state, true
}

// Put caches a Member or a NotMember answer. It ignores any other state.
func (c *Cache) Put(key string, state segment.State, now time.Time) {
	if state != segment.Member && state != segment.NotMember {
		return // Unknown and anything else is never cached
	}

	ttl := c.negativeTTL
	if state == segment.Member {
		ttl = c.ttl
	}

	shd := c.shardOf(key)
	cur := c.gen.Load()

	shd.mu.Lock()
	defer shd.mu.Unlock()

	if ent := shd.m[key]; ent != nil {
		ent.state, ent.expires, ent.gen = state, now.Add(ttl), cur
		ent.unlink()
		shd.pushFront(ent)

		return
	}

	// a full shard gives the node of its least recently used entry to the new one: no allocation in steady state
	if len(shd.m) >= shd.max {
		ent := shd.tail.prev
		ent.unlink()
		delete(shd.m, ent.key)

		ent.key, ent.state, ent.expires, ent.gen = key, state, now.Add(ttl), cur
		shd.m[key] = ent
		shd.pushFront(ent)

		return
	}

	ent := &entry{key: key, state: state, expires: now.Add(ttl), gen: cur}
	shd.m[key] = ent
	shd.pushFront(ent)
	c.entries.Add(1)
}

// Clear drops every entry.
func (c *Cache) Clear() {
	for _, shd := range c.shards {
		shd.mu.Lock()
		removed := len(shd.m)
		clear(shd.m)
		shd.head.next, shd.tail.prev = &shd.tail, &shd.head

		if removed > 0 {
			c.entries.Add(-int64(removed))
		}

		shd.mu.Unlock()
	}
}

// Len is the number of entries held, expired ones included until they are read.
func (c *Cache) Len() int {
	return int(c.entries.Load())
}

// Generation is the generation of the version token: it grows on every change of the token.
func (c *Cache) Generation() uint64 { return c.gen.Load() }

func (c *Cache) shardOf(key string) *shard {
	return c.shards[maphash.String(c.seed, key)%uint64(len(c.shards))]
}
