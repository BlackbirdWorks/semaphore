// Package admintest holds an in-memory [segmentadmin.Store] with failure injection, for tests of the code that
// writes segments (the import and the commands of the CLI) that must not need a server.
package admintest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// cmdSScan is the command that pages the members of a set.
const cmdSScan = "SSCAN"

// readOnlyReply is the text of that reply, as the server words it.
const readOnlyReply = "READONLY You can't write against a read only replica"

// maxVersionDigits is the longest stored version that counts as a version: a longer number is not exact in the Lua
// double of [segmentadmin.MetaScript].
const maxVersionDigits = 15

// ErrInjected is the failure that [Fake.Fail] returns.
var ErrInjected = errors.New("injected failure")

// ErrLostReply is the failure of a call that was applied and whose reply was lost.
var ErrLostReply = errors.New("the reply was lost")

// ErrCrossSlot is the failure of a swap whose keys are not in one cluster slot.
var ErrCrossSlot = errors.New("CROSSSLOT keys in request don't hash to the same slot")

var _ segmentadmin.Store = (*Fake)(nil)

// errReadOnlyReply is the text of the reply of a replica to a write.
var errReadOnlyReply = errors.New(readOnlyReply)

// Fake is an in-memory store. It is safe for concurrent use. It records every call as "<OP> <key>" (never a member).
type Fake struct {
	lost     map[string]int
	lostAll  map[string]bool
	hashes   map[string]map[string]string
	ttls     map[string]time.Duration
	failures map[string]int
	failFrom map[string]int
	strs     map[string]string
	seen     map[string]int
	sets     map[string]map[string]struct{}
	after    map[string]func()
	metaOf   func(key string) map[string]string
	calls    []string
	pageSize int
	mu       sync.Mutex
	noUnlink bool
	twice    bool
	readOnly bool
}

// New returns an empty store.
func New() *Fake {
	return &Fake{
		sets:     map[string]map[string]struct{}{},
		strs:     map[string]string{},
		hashes:   map[string]map[string]string{},
		ttls:     map[string]time.Duration{},
		failures: map[string]int{},
		failFrom: map[string]int{},
		lost:     map[string]int{},
		lostAll:  map[string]bool{},
		seen:     map[string]int{},
		after:    map[string]func(){},
	}
}

// answersReadOnly tells whether a read-only endpoint answers the command.
func answersReadOnly(command string) bool {
	switch command {
	case "GET", "HGETALL", "PTTL", opSCAN, "SCARD", cmdSScan, "PING":
		return true
	default:
		return false
	}
}

// ReadOnly makes the store a replica from now on: every command that writes (a lock, a stage, a swap, a metadata
// write) fails with the error of a READONLY reply, and nothing is written; the reads answer.
func (f *Fake) ReadOnly() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.readOnly = true
}

// Fail makes the nth next call of an operation ("SADD", "SWAP", "UNLINK", "SET" ...) fail with [ErrInjected]; n is
// 1 for the next call.
func (f *Fake) Fail(op string, nth int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failures[op] = nth
}

// FailFrom makes every call of an operation from the nth on fail with [ErrInjected], as a store that stays down does.
func (f *Fake) FailFrom(op string, nth int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failFrom[op] = f.seen[op] + nth
}

// LoseReply makes the nth call of an operation ("SADD" of a batch, "SWAP") apply and then fail with
// [ErrLostReply], as a call whose reply never came back. With always, every call from the nth on does.
func (f *Fake) LoseReply(op string, nth int, always bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.lost[op], f.lostAll[op] = f.seen[op]+nth, always
}

// WithoutUnlink makes UNLINK an unknown command, as on a server that predates it.
func (f *Fake) WithoutUnlink() { f.noUnlink = true }

// WithPageSize makes the scans (SSCAN, SCAN) answer at most n items a page (the default is the count hint of the real
// calls, so one page for a small set), and with twice every page is answered a second time, as a SCAN may do.
func (f *Fake) WithPageSize(n int, twice bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.pageSize, f.twice = n, twice
}

// Calls returns the calls so far, in order.
func (f *Fake) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.calls...)
}

// Members returns the sorted members of a set.
func (f *Fake) Members(key string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := slices.AppendSeq(make([]string, 0, len(f.sets[key])), maps.Keys(f.sets[key]))

	slices.Sort(out)

	return out
}

// Keys returns the sorted names of every key.
func (f *Fake) Keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([]string, 0, len(f.sets)+len(f.strs)+len(f.hashes))
	for key := range f.sets {
		out = append(out, key)
	}

	for key := range f.hashes {
		out = append(out, key)
	}

	for key := range f.strs {
		out = append(out, key)
	}

	slices.Sort(out)

	return out
}

// TTLOf returns the expiry that was set on a key, zero for none.
func (f *Fake) TTLOf(key string) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.ttls[key]
}

// Close does nothing.
func (*Fake) Close() {}

// Ping implements [segmentadmin.Store].
func (f *Fake) Ping(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.enter(ctx, "PING", "")
}

// Seed puts members in a set, as the data of a test (the store has no such write).
func (f *Fake) Seed(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SADD", key)
	if err != nil {
		return 0, err
	}

	set := f.sets[key]
	if set == nil {
		set = map[string]struct{}{}
		f.sets[key] = set
	}

	var added int64

	for _, member := range members {
		if _, ok := set[member]; !ok {
			set[member] = struct{}{}
			added++
		}
	}

	if ttl > 0 {
		f.ttls[key] = ttl
	}

	return added, nil
}

// Unseed takes members out of a set, as the data of a test (the store has no such write).
func (f *Fake) Unseed(ctx context.Context, key string, members []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SREM", key)
	if err != nil {
		return 0, err
	}

	var removed int64

	for _, member := range members {
		if _, ok := f.sets[key][member]; ok {
			delete(f.sets[key], member)

			removed++
		}
	}

	if len(f.sets[key]) == 0 {
		delete(f.sets, key)
	}

	return removed, nil
}

// Subject is the fake as a subject of the shared cases: it seeds itself.
func (f *Fake) Subject() *Subject { return NewSubject(f, f.Seed, f.Unseed) }

// SetKeys implements [segmentadmin.Store].
func (f *Fake) SetKeys(ctx context.Context, keys []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SETKEYS", "")
	if err != nil {
		return 0, err
	}

	var created int64

	for _, key := range keys {
		if _, ok := f.strs[key]; !ok {
			f.strs[key] = "1"
			created++
		}
	}

	return created, nil
}

// Lock implements [segmentadmin.Store]: idempotent by the token, as the script is.
func (f *Fake) Lock(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	defer f.runAfter("LOCK")

	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "LOCK", key)
	if err != nil {
		return false, err
	}

	holder, held := f.strs[key]
	if held && holder != token {
		return false, f.lose("LOCK")
	}

	f.strs[key] = token
	f.ttls[key] = ttl

	return true, f.lose("LOCK")
}

// Renew implements [segmentadmin.Store]: only the holder's token pushes the life forward.
func (f *Fake) Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "RENEW", key)
	if err != nil {
		return false, err
	}

	if holder, held := f.strs[key]; !held || holder != token {
		return false, nil
	}

	f.ttls[key] = max(f.ttls[key], ttl) // never shortens

	return true, nil
}

// Claim implements [segmentadmin.Store]: it removes the stale key and records the last one only for the lock holder.
func (f *Fake) Claim(ctx context.Context, lock, last, stale, tmp, token string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "CLAIM", lock)
	if err != nil {
		return false, err
	}

	if f.strs[lock] != token {
		return false, nil
	}

	if stale != "" {
		delete(f.sets, stale)
		delete(f.strs, stale)
		delete(f.ttls, stale)
	}

	f.strs[last] = tmp

	return true, nil
}

// AfterCall runs fn once the call of an operation ("LOCK", "SWAP") has been applied and answered, without the
// lock of the fake held: it may use the fake, or cancel a context.
func (f *Fake) AfterCall(op string, fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.after[op] = fn
}

// Unlock implements [segmentadmin.Store]: the compare and delete.
func (f *Fake) Unlock(ctx context.Context, lock, last, committed, token string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "UNLOCK", lock)
	if err != nil {
		return err
	}

	if f.strs[lock] == token {
		delete(f.strs, lock)
		delete(f.strs, last)
		delete(f.ttls, lock)
	}

	if f.strs[committed] == token {
		delete(f.strs, committed)
	}

	return nil
}

// StageAdd implements [segmentadmin.Store]: the batch is written only while the lock holds the token, and only the
// first batch may create the temporary key.
func (f *Fake) StageAdd(
	ctx context.Context, stage *segmentadmin.Stage,
) (int64, segmentadmin.StageResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SADD", stage.Tmp)
	if err != nil {
		return 0, segmentadmin.Staged, err
	}

	if f.strs[stage.Lock] != stage.Token {
		return 0, segmentadmin.StageLockLost, nil
	}

	set := f.sets[stage.Tmp]
	if set == nil && !stage.First {
		return 0, segmentadmin.StageTempGone, nil
	}

	if set == nil {
		set = map[string]struct{}{}
		f.sets[stage.Tmp] = set
	}

	var added int64

	for _, member := range stage.Members {
		if _, ok := set[member]; !ok {
			set[member] = struct{}{}
			added++
		}
	}

	f.ttls[stage.Tmp], f.ttls[stage.Lock] = stage.TTL, max(f.ttls[stage.Lock], stage.LockTTL)

	return added, segmentadmin.Staged, f.lose("SADD")
}

// Commit implements [segmentadmin.Store]: the conditional swap, in one step as the script does it.
func (f *Fake) Commit(ctx context.Context, commit *segmentadmin.Commit) (segmentadmin.CommitResult, bool, error) {
	defer f.runAfter("SWAP")

	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SWAP", commit.Live)
	if err != nil {
		return segmentadmin.LockLost, false, err
	}

	result, fell, err := f.commitLocked(commit)
	if err != nil {
		return result, fell, err
	}

	return result, fell, f.lose("SWAP")
}

// Delete removes keys without a command and without a record, as an expiry would.
func (f *Fake) Delete(keys ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, key := range keys {
		delete(f.sets, key)
		delete(f.strs, key)
		delete(f.hashes, key)
		delete(f.ttls, key)
	}
}

// Put sets a string key without a command and without a record: another run that took a lock, say.
func (f *Fake) Put(key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.strs[key] = value
}

// Unlink implements [segmentadmin.Store].
func (f *Fake) Unlink(ctx context.Context, keys ...string) (int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	var removed int64

	for _, key := range keys {
		err := f.enter(ctx, "UNLINK", key)
		if err != nil {
			return removed, false, err
		}

		if f.exists(key) {
			removed++
		}

		delete(f.sets, key)
		delete(f.strs, key)
		delete(f.hashes, key)
		delete(f.ttls, key)
	}

	return removed, f.noUnlink, nil
}

// Announce implements [segmentadmin.Store].
func (f *Fake) Announce(ctx context.Context, guard *segmentadmin.Guard, key, value string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "ANNOUNCE", key)
	if err != nil {
		return err
	}

	err = f.checkGuard(guard)
	if err != nil {
		return err
	}

	f.strs[key] = value

	return nil
}

// SetValue implements [segmentadmin.Store].
func (f *Fake) SetValue(ctx context.Context, key, value string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SET", key)
	if err != nil {
		return err
	}

	f.strs[key] = value

	return nil
}

// Holder tells who holds a lock key: the token, and whether there is one. It reads without a call.
func (f *Fake) Holder(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	token, held := f.strs[key]

	return token, held
}

// LinkMeta makes the store read the metadata hash of a segment from elsewhere (the in-memory store of the segment
// writer keeps the metadata in a double of its own, where a real server has one keyspace): read returns the fields of
// the hash at the key, none for a key that does not exist. [Fake.Fields] then reads that hash.
func (f *Fake) LinkMeta(read func(key string) map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.metaOf = read
}

// Value implements [segmentadmin.Store].
func (f *Fake) Value(ctx context.Context, key string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "GET", key)
	if err != nil {
		return "", false, err
	}

	val, ok := f.strs[key]

	return val, ok, nil
}

// SCard implements [segmentadmin.Store].
func (f *Fake) SCard(ctx context.Context, key string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SCARD", key)
	if err != nil {
		return 0, err
	}

	return int64(len(f.sets[key])), nil
}

// KeyTTL implements [segmentadmin.Store].
func (f *Fake) KeyTTL(ctx context.Context, key string) (bool, time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "PTTL", key)
	if err != nil {
		return false, 0, err
	}

	return f.exists(key), f.ttls[key], nil
}

// CountKeys implements [segmentadmin.Store].
func (f *Fake) CountKeys(ctx context.Context, prefix string, limit int) (int, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "SCAN", prefix)
	if err != nil {
		return 0, false, err
	}

	count := len(f.keysWith(prefix))

	if count > limit {
		return limit, true, nil
	}

	return count, false, nil
}

// EachMember implements [segmentadmin.Store].
func (f *Fake) EachMember(ctx context.Context, key string, visit func(members []string) error) error {
	f.mu.Lock()

	err := f.enter(ctx, cmdSScan, key)
	if err != nil {
		f.mu.Unlock()

		return err
	}

	items := make([]string, 0, len(f.sets[key]))
	for member := range f.sets[key] {
		items = append(items, member)
	}

	pages := f.pages(items)

	f.mu.Unlock()

	return eachPage(pages, visit)
}

// EachKey implements [segmentadmin.Store]: the keys of every type that start with the prefix.
func (f *Fake) EachKey(ctx context.Context, prefix string, visit func(keys []string) error) error {
	f.mu.Lock()

	err := f.enter(ctx, "SCAN", prefix)
	if err != nil {
		f.mu.Unlock()

		return err
	}

	pages := f.pages(f.keysWith(prefix))

	f.mu.Unlock()

	// the contract of a store: a panic of visit is an error, like in the stores of the servers
	var eachErr error

	panicErr := panicguard.Call(ctx, "visit of keys", func() { eachErr = eachPage(pages, visit) })
	if panicErr != nil {
		return fmt.Errorf("visit keys: %w", panicErr)
	}

	return eachErr
}

func eachPage(pages [][]string, visit func([]string) error) error {
	for _, page := range pages {
		err := visit(page)
		if err != nil {
			return err
		}
	}

	return nil
}

// Fields implements [segmentadmin.Store].
func (f *Fake) Fields(ctx context.Context, key string) ([]segmentadmin.Field, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "HGETALL", key)
	if err != nil {
		return nil, false, err
	}

	if _, isString := f.strs[key]; isString {
		return nil, false, fmt.Errorf("%w: HGETALL: %w", segmentadmin.ErrStore, segmentadmin.ErrWrongType)
	}

	hash := f.hashes[key]
	if f.metaOf != nil {
		hash = f.metaOf(key)
	}

	out := make([]segmentadmin.Field, 0, len(hash))
	for name, value := range hash {
		out = append(out, segmentadmin.Field{Name: name, Value: value})
	}

	slices.SortFunc(out, func(a, b segmentadmin.Field) int { return strings.Compare(a.Name, b.Name) })

	return out, len(out) > 0, nil
}

// ApplySet implements [segmentadmin.Store]: every batch is one step, and a lock that is not the token's ends it.
func (f *Fake) ApplySet(ctx context.Context, apply *segmentadmin.Apply) (int64, bool, error) {
	defer f.runAfter("APPLY")

	f.mu.Lock()
	defer f.mu.Unlock()

	var (
		changed int64
		held    = true
	)

	for _, batch := range apply.Steps() {
		err := f.enter(ctx, "APPLY", apply.Key)
		if err != nil {
			return changed, held, err
		}

		if f.strs[apply.Lock] != apply.Token {
			held = false

			continue
		}

		f.ttls[apply.Lock] = max(f.ttls[apply.Lock], apply.TTL)
		set := f.sets[apply.Key]

		for _, member := range batch {
			_, present := set[member]

			switch {
			case apply.Remove && present:
				delete(set, member)

				changed++
			case !apply.Remove && !present:
				if set == nil {
					set = map[string]struct{}{}
					f.sets[apply.Key] = set
				}

				set[member] = struct{}{}

				changed++
			}
		}

		if len(set) == 0 {
			delete(f.sets, apply.Key)
		}

		err = f.lose("APPLY")
		if err != nil {
			return changed, held, err
		}
	}

	return changed, held, nil
}

// WriteMeta implements [segmentadmin.Store].
func (f *Fake) WriteMeta(
	ctx context.Context, guard *segmentadmin.Guard, key string, meta *segmentadmin.MetaWrite,
) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "META", key)
	if err != nil {
		return 0, err
	}

	err = f.checkGuard(guard)
	if err != nil {
		return 0, err
	}

	hash := f.hashes[key]
	if fmtVal, hasFmt := hash["format"]; hasFmt && fmtVal != "1" {
		return 0, segmentadmin.ErrUnsupportedFormat
	}

	if hash == nil {
		hash = map[string]string{}
		f.hashes[key] = hash
	}

	version := nextVersion(hash["version"])
	hash["version"] = strconv.FormatInt(version, 10)
	hash["updatedAt"] = meta.UpdatedAt

	setIfAbsent(hash, "epoch", meta.Epoch)

	applyFakeMetaFields(hash, meta)

	switch {
	case meta.VersionOnly:
	case meta.CountKey != "":
		hash["members"] = strconv.Itoa(len(f.sets[meta.CountKey]))
	case meta.HasMembers:
		hash["members"] = strconv.FormatInt(meta.Members, 10)
	default:
		delete(hash, "members")
	}

	if meta.ClearPending != "" && hash["pending"] == meta.ClearPending {
		delete(hash, "pending")
	}

	return version, nil
}

func applyFakeMetaFields(hash map[string]string, meta *segmentadmin.MetaWrite) {
	if meta.VersionOnly {
		// a writer that lost its lock leaves layout, mode, count, format and writer hints;
		// a record without layout/mode gets the writer's so that it decodes (HGET, then HSET).
		setIfAbsent(hash, "layout", meta.Layout)
		setIfAbsent(hash, "mode", meta.Mode)

		return
	}

	hash["layout"], hash["mode"] = meta.Layout, meta.Mode

	if meta.Format > 0 {
		hash["format"] = strconv.Itoa(meta.Format)
	}

	if meta.Normalize != "" {
		hash["normalize"] = meta.Normalize
	}

	if meta.MaxIDBytes > 0 {
		hash["maxIdBytes"] = strconv.Itoa(meta.MaxIDBytes)
	}

	if meta.Writer != "" {
		hash["writer"] = meta.Writer
	}
}

// SetPending implements [segmentadmin.Store].
func (f *Fake) SetPending(ctx context.Context, guard *segmentadmin.Guard, key, id string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "HSET", key)
	if err != nil {
		return "", err
	}

	err = f.checkGuard(guard)
	if err != nil {
		return "", err
	}

	if fmtVal, hasFmt := f.hashes[key]["format"]; hasFmt && fmtVal != "1" {
		return "", segmentadmin.ErrUnsupportedFormat
	}

	if f.hashes[key] == nil {
		f.hashes[key] = map[string]string{}
	}

	previous := f.hashes[key]["pending"]
	f.hashes[key]["pending"] = id

	return previous, nil
}

// ClearPending implements [segmentadmin.Store].
func (f *Fake) ClearPending(ctx context.Context, guard *segmentadmin.Guard, key, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.enter(ctx, "UNPEND", key)
	if err != nil {
		return err
	}

	err = f.checkGuard(guard)
	if err != nil {
		return err
	}

	if f.hashes[key]["pending"] == id {
		delete(f.hashes[key], "pending")
	}

	return nil
}

// exists tells whether a key of any type is there; the caller holds the lock.
func (f *Fake) exists(key string) bool {
	_, set := f.sets[key]
	_, str := f.strs[key]
	_, hash := f.hashes[key]

	return set || str || hash
}

// keysWith lists the keys of every type that start with the prefix, each once, as a scan of a server does; the
// caller holds the lock.
func (f *Fake) keysWith(prefix string) []string {
	seen := map[string]bool{}

	for key := range f.strs {
		seen[key] = strings.HasPrefix(key, prefix) || seen[key]
	}

	for key := range f.sets {
		seen[key] = strings.HasPrefix(key, prefix) || seen[key]
	}

	for key := range f.hashes {
		seen[key] = strings.HasPrefix(key, prefix) || seen[key]
	}

	var out []string

	for key, match := range seen {
		if match {
			out = append(out, key)
		}
	}

	return out
}

// pages cuts a sorted list into the pages that a scan answers.
func (f *Fake) pages(items []string) [][]string {
	slices.Sort(items)

	size := f.pageSize
	if size <= 0 {
		size = segmentadmin.ScanCount
	}

	var out [][]string

	for len(items) > 0 {
		cut := min(size, len(items))
		out = append(out, items[:cut:cut])

		if f.twice {
			out = append(out, items[:cut:cut])
		}

		items = items[cut:]
	}

	return out
}

// enter records a call and returns the injected failure or the end of the context. The caller holds the lock.
func (f *Fake) enter(ctx context.Context, command, key string) error {
	f.calls = append(f.calls, command+" "+key)

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("fake store: %w", err)
	}

	f.seen[command]++

	if f.readOnly && !answersReadOnly(command) {
		return fmt.Errorf("fake store: %w", segmentadmin.StoreErr(command, errReadOnlyReply, readOnlyReply))
	}

	if from := f.failFrom[command]; from > 0 && f.seen[command] >= from {
		return fmt.Errorf("%w: %s: %w", segmentadmin.ErrStore, command, ErrInjected)
	}

	if left := f.failures[command]; left > 0 {
		f.failures[command] = left - 1
		if left == 1 {
			return fmt.Errorf("%w: %s: %w", segmentadmin.ErrStore, command, ErrInjected)
		}
	}

	return nil
}

// lose tells whether the reply of the call that just ran is lost. The caller holds the lock and has applied the call.
func (f *Fake) lose(command string) error {
	nth := f.lost[command]
	if nth == 0 || f.seen[command] < nth || (!f.lostAll[command] && f.seen[command] > nth) {
		return nil
	}

	return fmt.Errorf("%w: %s: %w", segmentadmin.ErrStore, command, ErrLostReply)
}

// commitLocked applies the swap. The caller holds the lock.
func (f *Fake) commitLocked(commit *segmentadmin.Commit) (segmentadmin.CommitResult, bool, error) {
	for _, key := range []string{commit.Tmp, commit.Old, commit.Lock, commit.Committed, commit.Source} {
		if segmentadmin.Slot(key) != segmentadmin.Slot(commit.Live) {
			return segmentadmin.LockLost, false, ErrCrossSlot
		}
	}

	record := func() {
		f.strs[commit.Committed] = commit.Token

		if commit.Fingerprint == "" {
			delete(f.strs, commit.Source)
		} else {
			f.strs[commit.Source] = commit.Fingerprint
		}
	}

	switch {
	case f.strs[commit.Committed] == commit.Token:
		return segmentadmin.AlreadyCommitted, false, nil
	case f.strs[commit.Lock] != commit.Token:
		return segmentadmin.LockLost, false, nil
	case commit.Empty:
		delete(f.sets, commit.Live)
		delete(f.ttls, commit.Live)
		record()

		return segmentadmin.Committed, f.noUnlink, nil
	}

	set, ok := f.sets[commit.Tmp]

	switch {
	case !ok:
		return segmentadmin.TempGone, false, nil
	case int64(len(set)) < commit.Want:
		return segmentadmin.CountMismatch, false, nil
	}

	if live, exists := f.sets[commit.Live]; exists {
		f.sets[commit.Old] = live
		f.ttls[commit.Old] = commit.OldTTL
	}

	f.sets[commit.Live] = set
	delete(f.sets, commit.Tmp)
	delete(f.ttls, commit.Tmp)
	delete(f.ttls, commit.Live) // PERSIST

	record()

	return segmentadmin.Committed, false, nil
}

func (f *Fake) runAfter(op string) {
	f.mu.Lock()
	fn := f.after[op]
	f.mu.Unlock()

	if fn != nil {
		fn()
	}
}

// nextVersion is the version that follows a stored one, as [segmentadmin.MetaScript] counts it: a value that is not a
// plain non-negative integer of at most 15 digits (a damaged record) counts as zero.
func nextVersion(raw string) int64 {
	if raw == "" || len(raw) > maxVersionDigits {
		return 1
	}

	for _, r := range raw {
		if r < '0' || r > '9' {
			return 1
		}
	}

	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 1
	}

	return n + 1
}

// checkGuard is the check of the lock that the scripts of a server make in the step of the write; the caller holds the
// lock of the double.
func (f *Fake) checkGuard(guard *segmentadmin.Guard) error {
	_, token, err := guard.Script("")
	if err != nil {
		return fmt.Errorf("guard: %w", err)
	}

	if token != "" && f.strs[guard.Lock] != token {
		return segmentadmin.ErrNotHeld
	}

	return nil
}
