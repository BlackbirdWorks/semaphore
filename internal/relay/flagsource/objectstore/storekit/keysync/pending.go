package keysync

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// maxPending bounds the members of one file that wait for their key. A writer that lists keys it never writes must not
// make every delta read more than this many keys; the oldest are dropped first, and the full read (the backstop, at
// most 10 minutes by default) still finds a dropped key that lands.
const maxPending = 256

const msgPendingDropped = "flag file: more members wait for a key than the relay follows between full reads; " +
	"the oldest are read again only at the next full read"

// pendingMembers is the members of a file whose key was missing when it was read, oldest first, with the score they
// had. The score of a member that lands later does not move (a replicated store may deliver the member before the key
// and an older score than the sync mark leaves it outside the delta), so every delta reads these keys until they
// appear, the member leaves the set (the count differs and the next pass is a full read, which makes the list anew),
// the member has waited for a backstop interval or the list is full. A member that waited that long stays in the list
// (so that a full read does not start its time again) but is read by the full reads only, so that one bad writer run
// does not cost a read of its keys at every pass for ever. The
// list is memory only: the first pass after a start is a full read.
type pendingMembers struct {
	members []waiting
	// overflow is how many members the list does not follow because it is full; told is the count the last line
	// about it gave (a stuck backlog is told once, not at every pass).
	overflow, told int
}

// waiting is a member without a key, and when (elapsed) it was first seen so.
type waiting struct {
	Member

	since time.Duration
}

// withPending adds the pending members of a file that the delta does not want already.
func (r *Reader) withPending(file string, want []Member) []Member {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.elapsed()
	wanted := make(map[string]struct{}, len(want))

	for _, member := range want {
		wanted[member.Key] = struct{}{}
	}

	for _, w := range r.pending[file].members {
		if _, already := wanted[w.Key]; !already && !r.aged(now, w) {
			want = append(want, w.Member)
		}
	}

	return want
}

// aged tells that the member has waited for a backstop interval.
func (r *Reader) aged(now time.Duration, w waiting) bool { return now-w.since >= r.backstop }

// settlePending makes the list of a file after a delta read the members want: the ones whose key was not found and
// that the set holds no item for are pending, the ones read are not.
func (r *Reader) settlePending(
	file, prefix string, set *deltaset.Set, want []Member, items []deltaset.Item,
) {
	found := make(map[string]struct{}, len(items))
	for _, item := range items {
		found[item.Key] = struct{}{}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.elapsed()
	held := r.pending[file]
	next := held.members[:0:0]
	listed := make(map[string]struct{}, len(held.members))

	for _, w := range held.members {
		if _, ok := found[strings.TrimPrefix(w.Key, prefix)]; !ok {
			next = append(next, w)
			listed[w.Key] = struct{}{}
		}
	}

	// a full list keeps the members it follows: the ones the delta lists again and again (a mark that does not move)
	// must not push them out, nor be counted again at every pass
	refused := 0

	for _, member := range want {
		name := strings.TrimPrefix(member.Key, prefix)
		_, read := found[name]
		_, known := set.Held(name)
		_, kept := listed[member.Key]

		switch {
		case read || known || kept:
		case len(next) >= maxPending:
			refused++
		default:
			next = append(next, waiting{Member: member, since: now})
			listed[member.Key] = struct{}{}
		}
	}

	held.members, held.overflow = next, max(held.overflow, refused)
	r.pending[file] = held
}

// replacePending makes the list of a file after a full read: the members of the set that have no key, with the time
// they were first seen so when the list held them already (the list is replaced, not added to).
func (r *Reader) replacePending(file, prefix string, snap Snapshot, items []deltaset.Item) {
	found := make(map[string]struct{}, len(items))
	for _, item := range items {
		found[item.Key] = struct{}{}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.elapsed()
	held := r.pending[file]

	var next []waiting

	for _, member := range snap.Members {
		name, ok := strings.CutPrefix(member.Key, prefix)
		if _, read := found[name]; !ok || read {
			continue
		}

		w := waiting{Member: member, since: now}
		if i := slices.IndexFunc(held.members, func(h waiting) bool { return h.Key == member.Key }); i >= 0 {
			w.since = held.members[i].since
		}

		next = append(next, w)
	}

	// oldest first, so that the cap drops the oldest
	slices.SortStableFunc(next, func(a, b waiting) int { return cmp.Compare(a.Score, b.Score) })

	held.overflow = max(len(next)-maxPending, 0)
	held.members = capPending(next)
	r.pending[file] = held
}

// capPending drops the oldest members above [maxPending].
func capPending(members []waiting) []waiting {
	if over := len(members) - maxPending; over > 0 {
		return slices.Clone(members[over:])
	}

	return members
}

// reportPending logs, after a pass has read everything, that the list is full: the count, never a key, and only when
// the count is not the one the last line gave.
func (r *Reader) reportPending(ctx context.Context, file string) {
	r.mu.Lock()
	held := r.pending[file]
	over, told := held.overflow, held.told
	held.told = over
	r.pending[file] = held
	r.mu.Unlock()

	if over == 0 || over == told {
		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgPendingDropped,
		slog.String("store", r.name), slog.String("file", file), slog.Int("dropped", over))
}
