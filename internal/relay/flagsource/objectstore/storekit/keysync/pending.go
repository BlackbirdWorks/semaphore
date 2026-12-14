package keysync

import (
	"context"
	"log/slog"
	"slices"
	"strings"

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
// appear, the member leaves the set (the count differs and the next pass is a full read, which makes the list anew) or
// the list is full. The list is memory only: the first pass after a start is a full read.
type pendingMembers struct {
	members []Member
	// dropped is how many members the cap pushed out since the last line about it.
	dropped int
}

// withPending adds the pending members of a file that the delta does not want already.
func (r *Reader) withPending(file string, want []Member) []Member {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, member := range r.pending[file].members {
		if !slices.ContainsFunc(want, func(m Member) bool { return m.Key == member.Key }) {
			want = append(want, member)
		}
	}

	return want
}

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

	held := r.pending[file]
	next := held.members[:0:0]

	for _, member := range held.members {
		if _, ok := found[strings.TrimPrefix(member.Key, prefix)]; !ok {
			next = append(next, member)
		}
	}

	for _, member := range want {
		name := strings.TrimPrefix(member.Key, prefix)
		_, read := found[name]
		_, known := set.Held(name)

		if !read && !known && !slices.ContainsFunc(next, func(m Member) bool { return m.Key == member.Key }) {
			next = append(next, member)
		}
	}

	held.members = r.capPending(&held, next)
	r.pending[file] = held
}

// replacePending makes the list of a file after a full read: the members of the set that have no key.
func (r *Reader) replacePending(file, prefix string, snap Snapshot, items []deltaset.Item) {
	found := make(map[string]struct{}, len(items))
	for _, item := range items {
		found[item.Key] = struct{}{}
	}

	var next []Member

	for _, member := range snap.Members {
		name, ok := strings.CutPrefix(member.Key, prefix)
		if _, read := found[name]; ok && !read {
			next = append(next, member)
		}
	}

	// oldest first, so that the cap drops the oldest
	slices.SortStableFunc(next, func(a, b Member) int { return int(a.Score - b.Score) })

	r.mu.Lock()
	defer r.mu.Unlock()

	held := r.pending[file]
	held.members = r.capPending(&held, next)
	r.pending[file] = held
}

// capPending drops the oldest members above [maxPending] and counts them.
func (r *Reader) capPending(held *pendingMembers, members []Member) []Member {
	if over := len(members) - maxPending; over > 0 {
		held.dropped += over
		members = slices.Clone(members[over:])
	}

	return members
}

// reportPending logs, after a pass has read everything, that the cap dropped members: the count, never a key.
func (r *Reader) reportPending(ctx context.Context, file string) {
	r.mu.Lock()
	held := r.pending[file]
	dropped := held.dropped
	held.dropped = 0
	r.pending[file] = held
	r.mu.Unlock()

	if dropped == 0 {
		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgPendingDropped,
		slog.String("store", r.name), slog.String("file", file), slog.Int("dropped", dropped))
}
