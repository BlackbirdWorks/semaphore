package deltaset

import (
	"slices"
	"strings"
	"sync"
)

// KeyStats are the [Stats] of the set of one file.
type KeyStats struct {
	// Key is the file key.
	Key   string
	Stats Stats
}

type member struct {
	set  *Set
	pass sync.Mutex
}

// Group holds one [Set] per file key for an adapter: it creates a set on first use with the config of the group, runs
// one pass per file at a time (files in parallel), and forgets files that left the configuration or the listing. It
// starts no goroutine.
type Group struct {
	members map[string]*member
	cfg     Config
	mu      sync.Mutex
}

// NewGroup is an empty group whose sets use cfg. It fails with [ErrInvalidConfig] for a config that [Config.Validate]
// refuses.
func NewGroup(cfg Config) (*Group, error) {
	err := cfg.Validate()
	if err != nil {
		return nil, err
	}

	return &Group{cfg: cfg, members: map[string]*member{}}, nil
}

// Pass runs fn with the set of key, created when the key is new. Passes of one key run one at a time, so Plan, the read
// and Full or Delta are one unit; passes of other keys are not held up. A panic in fn releases the key and leaves the
// set as it was (the set changes only inside Full and Delta). The error of fn is returned as it is.
func (g *Group) Pass(key string, fn func(set *Set) error) error {
	m, err := g.member(key)
	if err != nil {
		return err
	}

	m.pass.Lock()
	defer m.pass.Unlock()

	return fn(m.set)
}

func (g *Group) member(key string) (*member, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if m, ok := g.members[key]; ok {
		return m, nil
	}

	set, err := New(g.cfg)
	if err != nil {
		return nil, err
	}

	m := &member{set: set}
	g.members[key] = m

	return m, nil
}

// Forget drops the set of key. A pass in flight finishes on the set it holds; the next pass of the key starts afresh.
func (g *Group) Forget(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	delete(g.members, key)
}

// Retain drops the sets of every key not in keys.
func (g *Group) Retain(keys []string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for key := range g.members {
		if !slices.Contains(keys, key) {
			delete(g.members, key)
		}
	}
}

// Stats is the stats of every set, sorted by key.
func (g *Group) Stats() []KeyStats {
	g.mu.Lock()
	members := make(map[string]*member, len(g.members))

	for key, m := range g.members {
		members[key] = m
	}

	g.mu.Unlock()

	out := make([]KeyStats, 0, len(members))
	for key, m := range members {
		out = append(out, KeyStats{Key: key, Stats: m.set.Stats()})
	}

	slices.SortFunc(out, func(a, b KeyStats) int { return strings.Compare(a.Key, b.Key) })

	return out
}
