// Package segmentstest has an in-memory [store.Store] with failure injection, for tests of code that uses the segment
// writer without a server, and a contract suite ([RunContract]) that every adapter must pass.
package segmentstest

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// defaultPage is the size of a page of a scan.
const defaultPage = 1000

var (
	// ErrInjected is the failure that [Memory.Fail] and [Memory.FailFrom] return.
	ErrInjected = errors.New("injected failure")
	// ErrEmpty is returned by a replacement without a member that was not allowed to be empty.
	ErrEmpty = errors.New("empty replacement")
	// ErrNoLock is returned by a replacement whose token does not hold the lock.
	ErrNoLock = errors.New("the lock does not hold the token")
)

var _ store.Store = (*Memory)(nil)

// Memory is an in-memory store. It is safe for concurrent use. It records every call as "<OP> <name>" (never a
// member).
type Memory struct {
	members  map[string]map[string]struct{}
	locks    map[string]string
	lockExp  map[string]time.Time
	lockTTLs map[string]time.Duration
	values   map[string]string
	metas    map[string]store.Meta
	lost     map[string]int
	failures map[string]int
	failFrom map[string]int
	seen     map[string]int
	after    map[string]func()
	before   map[string]func()
	linked   func(ref *store.Ref) (string, bool)
	calls    []string
	shapes   [][]int
	pageSize int
	mu       sync.Mutex
	twice    bool
	expiry   bool
}

// NewMemory returns an empty store.
func NewMemory() *Memory {
	return &Memory{
		members: map[string]map[string]struct{}{}, locks: map[string]string{}, lockExp: map[string]time.Time{},
		lockTTLs: map[string]time.Duration{}, values: map[string]string{},
		metas: map[string]store.Meta{}, lost: map[string]int{}, failures: map[string]int{}, failFrom: map[string]int{},
		seen: map[string]int{}, after: map[string]func(){},
		before: map[string]func(){},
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

// BeforeCall runs fn at the start of a write call ("APPLY", "PUT"), before the store takes its own lock and so
// without it held: a test blocks the call there, to see how many calls are in flight at once.
func (m *Memory) BeforeCall(op string, fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.before[op] = fn
}

// WithPageSize makes a scan answer at most n ids a page, and with twice every page a second time, as a SCAN may do.
func (m *Memory) WithPageSize(n int, twice bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.pageSize, m.twice = n, twice
}

// WithLockExpiry makes the locks of the store live by the elapsed reading of modules/core/clock (which a test drives
// with clocktest), as a server does: a lock taken or renewed for a ttl is free once that time has passed, and a call
// that carries a ttl (Lock, Apply) pushes the end forward when the token holds the lock. Without it a lock never ends
// by itself (only [Memory.Expire] ends it), which is what most tests want. A lock set by [Memory.Hold] has no end.
func (m *Memory) WithLockExpiry() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.expiry = true
}

// LinkLock makes the store ask another source who holds the lock of a segment when no call of this store does: the
// commands store of a command line tool that holds the lock of its import on the same server as the writer, where a
// real server has one keyspace and the double of the tests has two. A lock that the source reports is another writer's:
// [Memory.Lock] refuses it, and a guarded write with another token is refused.
func (m *Memory) LinkLock(holder func(ref *store.Ref) (token string, held bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.linked = holder
}

// Heal ends the failures that [Memory.Fail], [Memory.FailFrom] and [Memory.LoseReply] set for an operation.
func (m *Memory) Heal(operation string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.failures, operation)
	delete(m.failFrom, operation)
	delete(m.lost, operation)
}

// Shapes returns, for each call of Apply so far, the number of ids in each of its batches: how the writer cut and
// pipelined the ids (never an id).
func (m *Memory) Shapes() [][]int {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([][]int, len(m.shapes))
	for i, shape := range m.shapes {
		out[i] = slices.Clone(shape)
	}

	return out
}

// Calls returns the calls so far, in order.
func (m *Memory) Calls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.calls)
}

// Members returns the sorted members of a segment.
func (m *Memory) Members(ref *store.Ref) []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.sorted(ref)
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
	delete(m.lockExp, ref.Key)
}

// Held tells whether the lock of the segment is held.
func (m *Memory) Held(ref *store.Ref) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, held := m.holder(ref)

	return held
}

// LockTTL is the life that the last successful [Memory.Lock] of the segment asked for, zero when none was taken. It
// stays after the lock is released, so a test reads it once the call that took the lock has ended. It makes no call.
func (m *Memory) LockTTL(ref *store.Ref) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.lockTTLs[ref.Key]
}

// Version reads a version key without a call.
func (m *Memory) Version(key string) string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.values[key]
}

// Hash reads a metadata record without a call, as the hash that a Valkey adapter keeps (names and values).
func (m *Memory) Hash(key string) map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()

	meta := m.metas[key]
	out := map[string]string{}

	if meta.Version > 0 {
		out["version"] = strconv.FormatInt(meta.Version, 10)
		out["updatedAt"] = meta.UpdatedAt.Format(time.RFC3339Nano)
		out["layout"], out["mode"] = string(meta.Layout), string(meta.Mode)

		if meta.Epoch != "" {
			out["epoch"] = meta.Epoch
		}
	}

	if meta.Format > 0 {
		out["format"] = strconv.Itoa(meta.Format)
	}

	if meta.Normalize != "" {
		out["normalize"] = meta.Normalize
	}

	if meta.HasMaxIDBytes {
		out["maxIdBytes"] = strconv.Itoa(meta.MaxIDBytes)
	}

	if meta.Writer != "" {
		out["writer"] = meta.Writer
	}

	if meta.HasMembers {
		out["members"] = strconv.FormatInt(meta.Members, 10)
	}

	if meta.Pending != "" {
		out["pending"] = meta.Pending
	}

	return out
}

// PlantRawMeta stores a metadata record directly without a call or lock (for testing unsupported formats).
func (m *Memory) PlantRawMeta(key string, meta *store.Meta) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if meta == nil {
		delete(m.metas, key)

		return
	}

	m.metas[key] = *meta
}

// PlantMeta writes a metadata record without a call and without a lock, as the record of an earlier writer: a test sets
// up state with it. It returns the new version.
func (m *Memory) PlantMeta(key string, meta *store.MetaWrite) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.writeMetaLocked(key, meta)
}

// Wipe deletes the members of a segment and its metadata record without a call and without a lock, as a flush, a
// failover without the data, or a person does: the next writer creates the record again, counting from one.
func (m *Memory) Wipe(ref *store.Ref, metaKey string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.members, ref.Key)
	delete(m.metas, metaKey)
}

// PlantValue sets a version key without a call and without a lock.
func (m *Memory) PlantValue(key, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.values[key] = value
}

// Expire ends the life of the lock of a segment, as its ttl does when it has passed.
func (m *Memory) Expire(ref *store.Ref) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.locks, ref.Key)
	delete(m.lockExp, ref.Key)
}

// LoseReply makes the nth next call of an operation ("APPLY", "REPLACE") take effect and then fail with
// [ErrInjected], as a call does whose reply was lost. A lost REPLACE wraps [store.ErrMaybeChanged].
func (m *Memory) LoseReply(op string, nth int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lost[op] = nth
}

// Lock implements [store.Store].
func (m *Memory) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	defer m.runAfter("LOCK")

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "LOCK", ref.Name)
	if err != nil {
		return false, err
	}

	holder, held := m.holder(ref)
	if held && holder != token {
		return false, nil
	}

	m.locks[ref.Key] = token
	m.lockTTLs[ref.Key] = ttl
	delete(m.lockExp, ref.Key)
	m.push(ref, ttl)

	return true, nil
}

// Renew implements [store.Store]: strict, the token must hold a lock that has not lived its ttl.
func (m *Memory) Renew(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) error {
	defer m.runAfter("RENEW")

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "RENEW", ref.Name)
	if err != nil {
		return err
	}

	holder, held := m.holder(ref)
	if !held || holder != token {
		return fmt.Errorf("renew: %w", store.ErrLockNotHeld)
	}

	if m.expiry && ttl > 0 { // never shortens the life of the lock
		end := clock.Mono().Add(ttl)
		if old, has := m.lockExp[ref.Key]; !has || end.After(old) {
			m.lockExp[ref.Key] = end
		}
	}

	return nil
}

// Unlock implements [store.Store].
func (m *Memory) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	defer m.runAfter("UNLOCK")

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "UNLOCK", ref.Name)
	if err != nil {
		return err
	}

	if m.locks[ref.Key] == token {
		delete(m.locks, ref.Key)
		delete(m.lockExp, ref.Key)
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
	m.runBefore("APPLY")

	defer m.runAfter("APPLY")

	if change.Token == "" {
		return 0, false, fmt.Errorf("%w: apply needs a token", store.ErrBadOptions)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	var (
		changed int64
		held    = true
		shape   = make([]int, len(change.Batches))
	)

	for i, batch := range change.Batches {
		shape[i] = len(batch)
	}

	m.shapes = append(m.shapes, shape)

	for _, batch := range change.Batches {
		err := m.enter(ctx, "APPLY", ref.Name)
		if err != nil {
			return changed, held, err
		}

		if holder, is := m.holder(ref); !is || holder != change.Token {
			held = false

			continue
		}

		m.push(ref, change.TTL)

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

	return changed, held, m.takeLost("APPLY")
}

// Replace implements [store.Store], as the Valkey adapter does: the keys layout cannot be replaced; a lock that
// another token holds, or that has ended, refuses the swap (it never takes a lock); the lock stays with the token.
func (m *Memory) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	defer m.runAfter("REPLACE")

	if rep.Token == "" {
		return 0, fmt.Errorf("%w: replace needs a token", store.ErrBadOptions)
	}

	next := map[string]struct{}{}

	for id := range rep.IDs {
		next[id] = struct{}{}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "REPLACE", ref.Name)
	if err != nil {
		return 0, err
	}

	if ref.Layout == store.LayoutKeys {
		return 0, store.ErrUnsupported
	}

	holder, held := m.holder(ref)

	switch {
	case !held || holder != rep.Token: // strict, as Renew: a lock that ended is never taken again for the swap
		return 0, fmt.Errorf("%w: %w", store.ErrLockNotHeld, ErrNoLock)
	case len(next) == 0 && !rep.AllowEmpty:
		return 0, ErrEmpty
	}

	m.members[ref.Key] = next
	m.push(ref, rep.TTL) // the lock stays with the token: the writer records the change under it, then releases it

	writes := int64((len(next)+rep.BatchSize-1)/rep.BatchSize) + 1

	return writes, m.takeLost("REPLACE")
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
func (m *Memory) Announce(ctx context.Context, lease *store.Lease, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "ANNOUNCE", key)
	if err != nil {
		return err
	}

	err = m.guard(lease)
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
func (m *Memory) WriteMeta(ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "WRITEMETA", key)
	if err != nil {
		return 0, err
	}

	err = m.guard(lease)
	if err != nil {
		return 0, err
	}

	if existing := m.metas[key]; existing.FormatUnsupported || (existing.Format != 0 && existing.Format != 1) {
		return 0, fmt.Errorf("memory store: %w", store.ErrUnsupportedFormat)
	}

	return m.writeMetaLocked(key, meta), nil
}

// SetPending implements [store.Store].
func (m *Memory) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	defer m.runAfter("SETPENDING")

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "SETPENDING", key)
	if err != nil {
		return "", err
	}

	err = m.guard(lease)
	if err != nil {
		return "", err
	}

	rec := m.metas[key]
	if rec.FormatUnsupported || (rec.Format != 0 && rec.Format != 1) {
		return "", fmt.Errorf("memory store: %w", store.ErrUnsupportedFormat)
	}

	previous := rec.Pending
	rec.Pending = id
	m.metas[key] = rec

	return previous, nil
}

// Check implements [store.Store]: the memory store holds any list.
func (*Memory) Check(context.Context, *store.Ref, iter.Seq[string], iter.Seq[string]) error {
	return nil
}

// Mark sets the pending mark of a metadata key as another writer would, without a context and without failure
// injection: a test sets up state with it.
func (m *Memory) Mark(key, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	rec := m.metas[key]
	rec.Pending = id
	m.metas[key] = rec
}

// ClearPending implements [store.Store].
func (m *Memory) ClearPending(ctx context.Context, lease *store.Lease, key, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "CLEARPENDING", key)
	if err != nil {
		return err
	}

	err = m.guard(lease)
	if err != nil {
		return err
	}

	rec := m.metas[key]
	if rec.Pending == id {
		rec.Pending = ""
		m.metas[key] = rec
	}

	return nil
}

// Concurrency implements [store.Store]: no preference, the writer decides.
func (*Memory) Concurrency() int { return 0 }

// Meta implements [store.Store].
func (m *Memory) Meta(ctx context.Context, key string) (store.Meta, bool, error) {
	defer m.runAfter("META")

	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "META", key)
	if err != nil {
		return store.Meta{}, false, err
	}

	meta := m.metas[key]
	if meta.FormatUnsupported || (meta.Format != 0 && meta.Format != 1) {
		return meta, true, fmt.Errorf("memory store: %w: format %s", store.ErrUnsupportedFormat, meta.FormatLabel())
	}

	return meta, meta.Version > 0, nil
}

// Add implements [store.Store]: it adds the members with no check of the lock.
func (m *Memory) Add(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	return m.put(ctx, ref, ids, false)
}

// Remove implements [store.Store]: it removes the members with no check of the lock.
func (m *Memory) Remove(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	return m.put(ctx, ref, ids, true)
}

// Writes counts the calls that changed members with no lock ([Memory.Put]) or under one ([Memory.Apply]).
func (m *Memory) Writes() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	count := 0

	for _, call := range m.calls {
		if strings.HasPrefix(call, "PUT ") || strings.HasPrefix(call, "APPLY ") || strings.HasPrefix(call, "REPLACE ") {
			count++
		}
	}

	return count
}

// put does the write of [Store.Add] and [Store.Remove]: it changes the members with no check of the lock.
func (m *Memory) put(ctx context.Context, ref *store.Ref, ids []string, remove bool) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.enter(ctx, "PUT", ref.Name)
	if err != nil {
		return 0, err
	}

	set := m.set(ref)

	var changed int64

	for _, id := range ids {
		_, present := set[id]

		switch {
		case remove && present:
			delete(set, id)

			changed++
		case !remove && !present:
			set[id] = struct{}{}

			changed++
		}
	}

	return changed, nil
}

// takeLost tells whether the call that just took effect has lost its reply. The caller holds the lock.
func (m *Memory) takeLost(operation string) error {
	left := m.lost[operation]
	if left == 0 {
		return nil
	}

	m.lost[operation] = left - 1
	if left > 1 {
		return nil
	}

	if operation == "REPLACE" {
		return fmt.Errorf("memory store: %s: %w: %w", operation, store.ErrMaybeChanged, ErrInjected)
	}

	return fmt.Errorf("memory store: %s: %w", operation, ErrInjected)
}

func (m *Memory) sorted(ref *store.Ref) []string {
	out := slices.AppendSeq(make([]string, 0, len(m.members[ref.Key])), maps.Keys(m.members[ref.Key]))

	slices.Sort(out)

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
func (m *Memory) enter(ctx context.Context, opName, name string) error {
	m.calls = append(m.calls, opName+" "+name)

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("memory store: %w", err)
	}

	m.seen[opName]++

	if from := m.failFrom[opName]; from > 0 && m.seen[opName] >= from {
		return fmt.Errorf("memory store: %s: %w", opName, ErrInjected)
	}

	if left := m.failures[opName]; left > 0 {
		m.failures[opName] = left - 1
		if left == 1 {
			return fmt.Errorf("memory store: %s: %w", opName, ErrInjected)
		}
	}

	return nil
}

func (m *Memory) runBefore(op string) {
	m.mu.Lock()
	fn := m.before[op]
	m.mu.Unlock()

	if fn != nil {
		fn()
	}
}

func (m *Memory) runAfter(op string) {
	m.mu.Lock()
	fn := m.after[op]
	m.mu.Unlock()

	if fn != nil {
		fn()
	}
}

// guard is the check of every mutating call, made in the same critical section as the write: the lease must be valid
// and its token must hold a lock that has not ended. The caller holds the mutex.
func (m *Memory) guard(lease *store.Lease) error {
	err := lease.Check()
	if err != nil {
		return fmt.Errorf("memory store: %w", err)
	}

	holder, held := m.holder(lease.Ref)
	if !held || holder != lease.Token {
		return fmt.Errorf("memory store: %w", store.ErrLockNotHeld)
	}

	return nil
}

// holder returns the token that holds the lock of the segment; an expired lock is free. The caller holds the mutex.
func (m *Memory) holder(ref *store.Ref) (string, bool) {
	token, held := m.locks[ref.Key]
	if !held {
		if m.linked != nil {
			return m.linked(ref)
		}

		return "", false
	}

	if end, ends := m.lockExp[ref.Key]; m.expiry && ends && !clock.Mono().Before(end) {
		delete(m.locks, ref.Key)
		delete(m.lockExp, ref.Key)

		return "", false
	}

	return token, true
}

// push moves the end of the lock of the segment to ttl from now. The caller holds the mutex.
func (m *Memory) push(ref *store.Ref, ttl time.Duration) {
	if m.expiry && ttl > 0 {
		m.lockExp[ref.Key] = clock.Mono().Add(ttl)
	}
}

// writeMetaLocked is the write of a record; the caller holds the mutex.
func (m *Memory) writeMetaLocked(key string, meta *store.MetaWrite) int64 {
	rec := m.metas[key]
	rec.Version++

	if rec.Epoch == "" {
		rec.Epoch = meta.Epoch // set only when the record has none, in the same step
	}

	if meta.VersionOnly { // the writer lost the lock: the new holder's record wins, only the version moves
		rec.UpdatedAt = meta.UpdatedAt.UTC()

		if rec.Layout == "" { // a record that has none yet is given the writer's layout and mode: it must decode
			rec.Layout = meta.Layout
		}

		if rec.Mode == "" {
			rec.Mode = meta.Mode
		}

		if meta.ClearPending != "" && rec.Pending == meta.ClearPending {
			rec.Pending = ""
		}

		m.metas[key] = rec

		return rec.Version
	}

	rec.UpdatedAt, rec.Layout, rec.Mode = meta.UpdatedAt.UTC(), meta.Layout, meta.Mode
	rec.Members, rec.HasMembers = 0, meta.HasMembers

	applyMemoryMetaHints(&rec, meta)

	switch {
	case meta.CountSet != nil: // counted at the write, as the server does in its script
		rec.Members, rec.HasMembers = int64(len(m.members[meta.CountSet.Key])), true
	case meta.HasMembers:
		rec.Members = meta.Members
	}

	if meta.ClearPending != "" && rec.Pending == meta.ClearPending {
		rec.Pending = ""
	}

	m.metas[key] = rec

	return rec.Version
}

func applyMemoryMetaHints(rec *store.Meta, meta *store.MetaWrite) {
	if meta.Format > 0 {
		rec.Format = meta.Format
	}

	if meta.Normalize != "" {
		rec.Normalize = meta.Normalize
	}

	if meta.MaxIDBytes > 0 {
		rec.MaxIDBytes, rec.HasMaxIDBytes = meta.MaxIDBytes, true
	}

	if meta.Writer != "" {
		rec.Writer = meta.Writer
	}
}
