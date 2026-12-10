// Package segmentstest has an in-memory [store.Store] with failure injection, for tests of code that uses the segment
// writer without a server, and a contract suite ([RunContract]) that every adapter must pass.
package segmentstest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var (
	// ErrInjected is the failure that [Memory.Fail] and [Memory.FailFrom] return.
	ErrInjected = errors.New("injected failure")
	// ErrEmpty is returned by a replacement without a member that was not allowed to be empty.
	ErrEmpty = errors.New("empty replacement")
	// ErrNoLock is returned by a replacement whose token does not hold the lock.
	ErrNoLock = errors.New("the lock does not hold the token")
)

// defaultPage is the size of a page of a scan.
const defaultPage = 1000

// Memory is an in-memory store. It is safe for concurrent use. It records every call as "<OP> <name>" (never a
// member).
type Memory struct {
	members  map[string]map[string]struct{}
	locks    map[string]string
	values   map[string]string
	hashes   map[string]map[string]string
	failures map[string]int
	failFrom map[string]int
	seen     map[string]int
	after    map[string]func()
	calls    []string
	pageSize int
	mu       sync.Mutex
	twice    bool
}

var _ store.Store = (*Memory)(nil)

// NewMemory returns an empty store.
func NewMemory() *Memory {
	return &Memory{
		members: map[string]map[string]struct{}{}, locks: map[string]string{}, values: map[string]string{},
		hashes: map[string]map[string]string{}, failures: map[string]int{}, failFrom: map[string]int{},
		seen: map[string]int{}, after: map[string]func(){},
	}
}

// Fail makes the nth next call of an operation ("LOCK", "SCAN", "APPLY", "REPLACE", "ANNOUNCE", "WRITEMETA" ...) fail
// with [ErrInjected]; n is 1 for the next call.
func (m *Memory) Fail(op string, nth int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.failures[op] = nth
}

// FailFrom makes every call of an operation from the nth next one on fail, as a store that stays down does.
func (m *Memory) FailFrom(op string, nth int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.failFrom[op] = m.seen[op] + nth
}

// AfterCall runs fn once a call of an operation has been applied, without the lock of the store held: it may use the
// store or cancel a context.
func (m *Memory) AfterCall(op string, fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.after[op] = fn
}

// WithPageSize makes a scan answer at most n ids a page, and with twice every page a second time, as a SCAN may do.
func (m *Memory) WithPageSize(n int, twice bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.pageSize, m.twice = n, twice
}

// Calls returns the calls so far, in order.
func (m *Memory) Calls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.calls)
}

// Writes returns the calls that change a segment or announce a change, in order.
func (m *Memory) Writes() []string {
	return slices.DeleteFunc(m.Calls(), func(call string) bool {
		for _, op := range []string{"APPLY ", "REPLACE ", "ANNOUNCE ", "WRITEMETA "} {
			if len(call) >= len(op) && call[:len(op)] == op {
				return false
			}
		}

		return true
	})
}

// Members returns the sorted members of a segment.
func (m *Memory) Members(ref *store.Ref) []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.sorted(ref)
}

func (m *Memory) sorted(ref *store.Ref) []string {
	out := make([]string, 0, len(m.members[ref.Key]))
	for id := range m.members[ref.Key] {
		out = append(out, id)
	}

	slices.Sort(out)

	return out
}

// Seed puts members in a segment without a call.
func (m *Memory) Seed(ref *store.Ref, ids ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	set := m.set(ref)
	for _, id := range ids {
		set[id] = struct{}{}
	}
}

// Hold makes a token the holder of the lock of a segment, without a call: another writer.
func (m *Memory) Hold(ref *store.Ref, token string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.locks[ref.Key] = token
}

// Held tells whether the lock of the segment is held.
func (m *Memory) Held(ref *store.Ref) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, held := m.locks[ref.Key]

	return held
}

// Version reads a version key without a call.
func (m *Memory) Version(key string) string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.values[key]
}

// Hash reads a metadata hash without a call, as its names and values.
func (m *Memory) Hash(key string) map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return maps(m.hashes[key])
}

func maps(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for name, value := range in {
		out[name] = value
	}

	return out
}

func (m *Memory) set(ref *store.Ref) map[string]struct{} {
	set := m.members[ref.Key]
	if set == nil {
		set = map[string]struct{}{}
		m.members[ref.Key] = set
	}

	return set
}

// enter records a call and returns the injected failure or the end of the context. The caller holds the lock.
func (m *Memory) enter(ctx context.Context, op, name string) error {
	m.calls = append(m.calls, op+" "+name)

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("memory store: %w", err)
	}

	m.seen[op]++

	if from := m.failFrom[op]; from > 0 && m.seen[op] >= from {
		return fmt.Errorf("memory store: %s: %w", op, ErrInjected)
	}

	if left := m.failures[op]; left > 0 {
		m.failures[op] = left - 1
		if left == 1 {
			return fmt.Errorf("memory store: %s: %w", op, ErrInjected)
		}
	}

	return nil
}

func (m *Memory) runAfter(op string) {
	m.mu.Lock()
	fn := m.after[op]
	m.mu.Unlock()

	if fn != nil {
		fn()
	}
}

// Lock implements [store.Store].
func (m *Memory) Lock(ctx context.Context, ref *store.Ref, token string, _ time.Duration) (bool, error) {
	defer m.runAfter("LOCK")

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "LOCK", ref.Name)
	if err != nil {
		return false, err
	}

	holder, held := m.locks[ref.Key]
	if held && holder != token {
		return false, nil
	}

	m.locks[ref.Key] = token

	return true, nil
}

// Unlock implements [store.Store].
func (m *Memory) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "UNLOCK", ref.Name)
	if err != nil {
		return err
	}

	if m.locks[ref.Key] == token {
		delete(m.locks, ref.Key)
	}

	return nil
}

// Scan implements [store.Store].
func (m *Memory) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	m.mu.Lock()

	err := m.enter(ctx, "SCAN", ref.Name)
	if err != nil {
		m.mu.Unlock()

		return err
	}

	ids := m.sorted(ref)
	size := m.pageSize

	if size <= 0 {
		size = defaultPage
	}

	twice := m.twice

	m.mu.Unlock()

	for chunk := range slices.Chunk(ids, size) {
		for range 1 + btoi(twice) {
			err = page(slices.Clone(chunk))
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func btoi(on bool) int {
	if on {
		return 1
	}

	return 0
}

// Contains implements [store.Store].
func (m *Memory) Contains(ctx context.Context, ref *store.Ref, ids []string) ([]bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "CONTAINS", ref.Name)
	if err != nil {
		return nil, err
	}

	out := make([]bool, len(ids))

	for i, id := range ids {
		_, out[i] = m.members[ref.Key][id]
	}

	return out, nil
}

// Apply implements [store.Store]: every batch is one step, and a lock that is not the token's ends it.
func (m *Memory) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	defer m.runAfter("APPLY")

	m.mu.Lock()
	defer m.mu.Unlock()

	var (
		changed int64
		held    = true
	)

	for _, batch := range change.Batches {
		err := m.enter(ctx, "APPLY", ref.Name)
		if err != nil {
			return changed, held, err
		}

		if m.locks[ref.Key] != change.Token {
			held = false

			continue
		}

		set := m.set(ref)

		for _, id := range batch {
			_, present := set[id]

			switch {
			case change.Remove && present:
				delete(set, id)

				changed++
			case !change.Remove && !present:
				set[id] = struct{}{}

				changed++
			}
		}
	}

	return changed, held, nil
}

// Replace implements [store.Store].
func (m *Memory) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) error {
	defer m.runAfter("REPLACE")

	next := map[string]struct{}{}

	for id := range rep.IDs {
		next[id] = struct{}{}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "REPLACE", ref.Name)
	if err != nil {
		return err
	}

	switch {
	case m.locks[ref.Key] != rep.Token:
		return ErrNoLock
	case len(next) == 0 && !rep.AllowEmpty:
		return ErrEmpty
	}

	m.members[ref.Key] = next

	return nil
}

// Count implements [store.Store].
func (m *Memory) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "COUNT", ref.Name)
	if err != nil {
		return 0, false, err
	}

	count := len(m.members[ref.Key])
	if ref.Layout == store.LayoutKeys && count > limit {
		return int64(limit), true, nil
	}

	return int64(count), false, nil
}

// Announce implements [store.Store].
func (m *Memory) Announce(ctx context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "ANNOUNCE", key)
	if err != nil {
		return err
	}

	m.values[key] = value

	return nil
}

// Value implements [store.Store].
func (m *Memory) Value(ctx context.Context, key string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "VALUE", key)
	if err != nil {
		return "", false, err
	}

	value, ok := m.values[key]

	return value, ok, nil
}

// WriteMeta implements [store.Store].
func (m *Memory) WriteMeta(ctx context.Context, key string, meta *store.MetaWrite) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "WRITEMETA", key)
	if err != nil {
		return 0, err
	}

	hash := m.hashes[key]
	if hash == nil {
		hash = map[string]string{}
		m.hashes[key] = hash
	}

	version, _ := strconv.ParseInt(hash["version"], 10, 64)
	version++
	hash["version"] = strconv.FormatInt(version, 10)
	hash["updatedAt"], hash["layout"], hash["mode"] = meta.UpdatedAt, meta.Layout, meta.Mode

	members := meta.Members
	if meta.Relative {
		old, _ := strconv.ParseInt(hash["members"], 10, 64)
		members = max(old+meta.Members, 0)
	}

	hash["members"] = strconv.FormatInt(members, 10)

	return version, nil
}

// Meta implements [store.Store].
func (m *Memory) Meta(ctx context.Context, key string) ([]store.Field, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "META", key)
	if err != nil {
		return nil, false, err
	}

	out := make([]store.Field, 0, len(m.hashes[key]))
	for name, value := range m.hashes[key] {
		out = append(out, store.Field{Name: name, Value: value})
	}

	slices.SortFunc(out, func(a, b store.Field) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}

		return 0
	})

	return out, len(out) > 0, nil
}
