package deltaset

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

// KeyStats are the [Stats] of the set of one file.
type KeyStats struct {
	// Key is the file key.
	Key string
	// Cause is why a store that offers deltas reads the file in full at every pass, in the words of /info; the store
	// sets it, and empty means the file is read by deltas. A store that gives no cause leaves it empty.
	Cause Cause
	Stats Stats
}

// Cause is why a file that could be read by deltas is read in full at every pass.
type Cause string

// The causes a store can give.
const (
	// CauseDocumentsWithoutUpdateTime: a document of the file has no update time.
	CauseDocumentsWithoutUpdateTime Cause = "documentsWithoutUpdateTime"
	// CauseDuplicateNames: two documents of the file have one flag name.
	CauseDuplicateNames Cause = "duplicateNames"
	// CauseStaleUpdateTimes: the writers of the file do not keep the update times current.
	CauseStaleUpdateTimes Cause = "staleUpdateTimes"
	// CauseIndexDropped: the file read by deltas before and the index it needs is gone.
	CauseIndexDropped Cause = "indexDropped"
	// CauseStatementRefused: the server refuses the statement of the delta for a reason other than a missing index.
	CauseStatementRefused Cause = "statementRefused"
	// CauseStatementFailing: the statement of the delta keeps failing while the plain read of the file works.
	CauseStatementFailing Cause = "statementFailing"
)

type member struct {
	set *Set
	// pass is the lock of the file: a buffered channel of one, so that a waiter can give up with its context.
	pass chan struct{}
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

// Pass runs run with the set of key, created when the key is new. Passes of one key run one at a time, so Plan, the
// read and Full or Delta are one unit; passes of other keys are not held up. A pass that waits for the key gives up
// when ctx ends and returns its error (wrapped); the pass that holds the key is not affected. The store read inside
// run must carry its own deadline: a read that never returns holds the key. A panic in run releases the key, leaves
// the set as it was (the set changes only inside Full and Delta) and goes on to the caller, which guards the read. The
// error of run is returned as it is.
func (g *Group) Pass(ctx context.Context, key string, run func(set *Set) error) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("deltaset: pass not started: %w", err)
	}

	mem, err := g.member(key)
	if err != nil {
		return err
	}

	select {
	case mem.pass <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("deltaset: gave up waiting for the file: %w", ctx.Err())
	}

	defer func() { <-mem.pass }()

	return run(mem.set)
}

// Forget drops the set of key. A pass in flight finishes on the set it holds (the orphan: nothing in the group refers
// to it, so it is never put back and goes with the pass); the next pass of the key starts afresh, and may run while
// the orphan's pass still does.
func (g *Group) Forget(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	delete(g.members, key)
}

// Current is the set the group holds for key, or nil when it holds none (the key was never read, or it was dropped by
// [Group.Forget] or [Group.Retain]). A pass that still runs on a dropped set compares it with Current to know that it
// is an orphan, whose results the adapter must not keep.
func (g *Group) Current(key string) *Set {
	g.mu.Lock()
	defer g.mu.Unlock()

	mem, ok := g.members[key]
	if !ok {
		return nil
	}

	return mem.set
}

// Retain drops the sets of every key not in keys. An adapter calls it after every listing of files.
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
	members := maps.Clone(g.members)

	g.mu.Unlock()

	out := make([]KeyStats, 0, len(members))
	for key, mem := range members {
		out = append(out, KeyStats{Key: key, Stats: mem.set.Stats()})
	}

	slices.SortFunc(out, func(a, b KeyStats) int { return strings.Compare(a.Key, b.Key) })

	return out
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

	m := &member{set: set, pass: make(chan struct{}, 1)}
	g.members[key] = m

	return m, nil
}
