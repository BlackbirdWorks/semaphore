package keysync

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// AllScores asks [Source.Probe] for every member of the set.
const AllScores = -1

// backstopEvery is how often a full read is due when the config gives no interval. These stores read the whole file at
// every pass before the sorted set, so the 10 minutes still save nearly every read; and a change that the set cannot
// show (a key evicted, expired or deleted with its member left, a writer that stopped between its two commands, a
// writer clock more than the overlap behind) is seen at the next full read, so this is also the bound of that
// staleness.
const backstopEvery = 10 * time.Minute

// maxFullAttempts bounds the reads of one full read: a read whose keys differ from the members of a set that did not
// change is read again, as a flag that lived and died between the two reads of the set shows as a key with no member.
const maxFullAttempts = 3

// driftScanEvery is how often the keys under a prefix with a sorted set are listed by a SCAN to find the ones the set
// does not list (the first full read after the start does it too). Between two scans a full read reads the members and
// the unlisted keys the last scan found, so a key the writer did not add to the set is served within this time, and a
// listed key within a poll.
const driftScanEvery = time.Hour

// ErrRefused is the cause of a probe that the server refused (the ACL of the user lacks one of its commands): the file
// is then read in full at every pass, as before the sorted set.
var ErrRefused = errors.New("the sorted set cannot be read")

// ErrWrongType is the cause of a probe that found a key that is no sorted set where the set of the prefix belongs (a
// string named <prefix>:updated, for example a flag once called ":updated"): there is no usable set, and the file is
// read in full at every pass, as before the sorted set.
var ErrWrongType = errors.New("the key of the sorted set holds another kind of value")

// Source is what a [Reader] needs of the client of a store. Every error it returns is the final result of the store
// (already classified), except [ErrRefused] and [ErrWrongType].
type Source interface {
	// Probe is the atomic read of the set of a prefix ([Snapshot]): the members from since on (every member for
	// [AllScores]), the cardinality and the time of the server, with no write between them.
	Probe(ctx context.Context, prefix string, since int64) (Snapshot, error)
	// Scan lists the keys that start with prefix.
	Scan(ctx context.Context, prefix string) ([]string, error)
	// Values reads the string values of keys and hands each one that exists to visit; a total over limit is
	// [objectstore.ErrTooLarge].
	Values(ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error) error
}

// assembled is the last flag file the reader built for a file, and the set it was built from: a body is reused only
// for that set, so that a pass of a state that [Reader.Retain] dropped never answers for the state that replaced it.
type assembled struct {
	owner *deltaset.Set
	etag  string
	body  []byte
}

// Reader reads the flag files of a store from a [Source], one flag for each key under a prefix, and only what changed
// when the prefix has its sorted set. It holds the state of every file in a [deltaset.Group].
type Reader struct {
	src    Source
	group  *deltaset.Group
	cache  map[string]assembled
	broken storekit.LeftOut
	// why is the reason a file has no usable set, as it was logged; denied is when (elapsed) the server refused the
	// probe of a file; noMember is the number of keys without update time that the warning was given for.
	why      map[string]setState
	denied   map[string]time.Duration
	noMember map[string]int
	// lasting is the difference between keys and members that the last full read of a file ended with.
	lasting map[string]difference
	// drift is what the last drift scan of a file found, see [driftScanEvery].
	drift map[string]driftState
	// pending is the members of a file that wait for their key, see [pendingMembers].
	pending  map[string]pendingMembers
	elapsed  func() time.Duration
	name     string
	overlap  time.Duration
	backstop time.Duration
	mu       sync.Mutex
}

// difference identifies the keys and the members that disagree in one read: how many, and a hash of their names (a
// name is never kept or logged). Two reads with the same difference show the state of the store, not a race.
type difference struct {
	hash  uint64
	count int
}

// fullAttempt is one read of every key under a prefix, with the set read before it.
type fullAttempt struct {
	items  []deltaset.Item
	prefix string
	snap   Snapshot
	state  setState
	// usable tells that the set is there; counted that it was the same after the keys were read.
	usable  bool
	counted bool
	// primary tells that the set was read from a primary before the keys and, when it is usable, after them too.
	primary bool
}

// driftState is what the last drift scan of a file found: when (elapsed) and the keys under the prefix that the set did
// not list.
type driftState struct {
	unlisted []string
	at       time.Duration
}

// NewReader makes the reader of a store called name (in the lines it logs). The sets run in [deltaset.CountMode]:
// the mode of timing is not the caller's.
func NewReader(name string, src Source, timing deltaset.Config) (*Reader, error) {
	timing.Mode = deltaset.CountMode

	if timing.BackstopEvery == 0 {
		timing.BackstopEvery = backstopEvery
	}

	timing = timing.WithDefaults()

	group, err := deltaset.NewGroup(timing)
	if err != nil {
		return nil, fmt.Errorf("%s store: %w", name, err)
	}

	return &Reader{
		src: src, group: group, name: name, overlap: timing.Overlap, backstop: timing.BackstopEvery,
		elapsed: timing.Elapsed, cache: map[string]assembled{},
		why: map[string]setState{}, denied: map[string]time.Duration{}, noMember: map[string]int{},
		drift: map[string]driftState{}, pending: map[string]pendingMembers{},
		lasting: map[string]difference{},
	}, nil
}

// Stats is the state of the flag files held, sorted by file.
func (r *Reader) Stats() []deltaset.KeyStats { return r.group.Stats() }

// Retain keeps the state of the files and drops the state of every other file.
func (r *Reader) Retain(files []string) {
	r.group.Retain(files)

	r.mu.Lock()
	defer r.mu.Unlock()

	for file := range r.cache {
		if !slices.Contains(files, file) {
			delete(r.cache, file)
		}
	}

	r.why = keepFiles(r.why, files)
	r.denied = keepFiles(r.denied, files)
	r.noMember = keepFiles(r.noMember, files)
	r.lasting = keepFiles(r.lasting, files)
	r.drift = keepFiles(r.drift, files)
	r.pending = keepFiles(r.pending, files)
}

// keepFiles is the entries of held for the files given.
func keepFiles[V any](held map[string]V, files []string) map[string]V {
	maps.DeleteFunc(held, func(file string, _ V) bool { return !slices.Contains(files, file) })

	return held
}

// Get is one read of the flag file req.Key whose flags are the keys under prefix.
func (r *Reader) Get(ctx context.Context, req objectstore.GetRequest, prefix string) (objectstore.Object, error) {
	var obj objectstore.Object

	err := r.group.Pass(ctx, req.Key, func(set *deltaset.Set) error {
		res, err := r.read(ctx, set, req.Key, prefix, max(req.Limit, 0))
		if err != nil {
			return err
		}

		obj, err = r.answer(req, set, res)

		return err
	})
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("read object: %w", err)
	}

	return obj, nil
}

// RetainMatching keeps only the state of keys present in virtual and drops every other file's state.
func (r *Reader) RetainMatching(keys []string, virtual map[string]string) {
	files := make([]string, 0, len(keys))

	for _, key := range keys {
		if _, ok := virtual[key]; ok {
			files = append(files, key)
		}
	}

	r.Retain(files)
}

// GetFlagFile reads one virtual flag file, classifying context cancellation or expiry via classifyCtx.
func (r *Reader) GetFlagFile(
	ctx context.Context,
	req objectstore.GetRequest,
	prefix string,
	classifyCtx func(context.Context, error) error,
) (objectstore.Object, error) {
	obj, err := r.Get(ctx, req, prefix)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return objectstore.Object{}, classifyCtx(ctx, err)
		}

		return objectstore.Object{}, fmt.Errorf("flag file: %w", err)
	}

	return obj, nil
}

// read does the read that the plan says and commits it. A delta that the set refuses (the count differs) is followed
// by the full read in the same pass, and so is a delta whose sorted set is gone, refused or of another kind.
func (r *Reader) read(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	plan := set.Plan()

	if !plan.Full {
		snap, err := r.src.Probe(ctx, prefix, plan.Since)

		switch {
		case errors.Is(err, ErrRefused):
			r.markDenied(file)
			r.unavailable(ctx, set, file, setRefused)
		case errors.Is(err, ErrWrongType):
			r.unavailable(ctx, set, file, setWrongType)
		case err != nil:
			return deltaset.Result{}, fmt.Errorf("probe: %w", err)
		case !snap.present():
			// a set that is gone (or emptied) is no delta: while the full reads are spaced out a count that differs is
			// tolerated, and the flags the writer removed would stay served; the full read below finds the keys
		default:
			items, readErr := r.deltaItems(ctx, set, file, prefix, snap, limit)
			if readErr != nil {
				return deltaset.Result{}, readErr
			}

			res := set.Delta(snap.read(items, true))
			if res.Outcome == deltaset.Committed {
				r.logState(ctx, file, res.Transitions)
				r.reportUnreadable(ctx, file, set)
				r.reportMembers(ctx, file, set, true)
				r.reportPending(ctx, file)

				return res, nil
			}
		}
	}

	return r.fullRead(ctx, set, file, prefix, limit)
}

// deltaItems reads the keys of the members that the delta wants. A member whose key is gone, or holds no string, is no
// item: the keys are the truth, and the count says when they differ from the members.
func (r *Reader) deltaItems(
	ctx context.Context, set *deltaset.Set, file, prefix string, snap Snapshot, limit int64,
) ([]deltaset.Item, error) {
	want := r.withPending(file, snap.wanted(prefix, r.overlap, set.Held))
	keys := make([]string, 0, len(want))
	scores := make(map[string]int64, len(want))

	for _, member := range want {
		keys = append(keys, member.Key)
		scores[member.Key] = member.Score
	}

	items, err := r.items(ctx, prefix, keys, limit, func(key string) int64 { return scores[key] })
	if err != nil {
		return nil, err
	}

	r.settlePending(file, prefix, set, want, items)

	return items, nil
}

// items reads the values of keys under prefix as items; updated gives the update time of a key. A value that is no
// JSON is an unreadable item: the set keeps the definition it holds for that flag.
func (r *Reader) items(
	ctx context.Context, prefix string, keys []string, limit int64, updated func(key string) int64,
) ([]deltaset.Item, error) {
	items := make([]deltaset.Item, 0, len(keys))

	err := r.src.Values(ctx, keys, limit, func(key string, value []byte) error {
		item := deltaset.Item{Key: strings.TrimPrefix(key, prefix), Updated: updated(key)}

		def, err := definition(value)
		if err != nil {
			item.Unreadable = true
		} else {
			item.Definition = def
		}

		items = append(items, item)

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the values: %w", err)
	}

	return items, nil
}

// fullRead reads every key under the prefix: the keys are the truth for what exists and what it holds, the sorted set
// only gives the update times (a key with no member has none) and the count. A set that is absent, refused or of
// another kind leaves the file read in full at every pass. The count of a set is trusted only when the set is the
// same before the keys are read and after: a writer between the two would make the count of this read wrong.
//
// A read whose keys differ from the members of a set that did not change is read again (up to [maxFullAttempts]): a
// flag that lived and died between the two reads of the set shows as a key with no member. A difference that the next
// read shows again, or that the read of the pass before ended with, is the state of the store and no race: it is not
// read again, and the read goes to the set as [deltaset.Read.Inconsistent], so that its offset is recorded for the
// deltas but never taken for a change of the store.
func (r *Reader) fullRead(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	var got fullAttempt

	last := r.lastingDifference(file)
	attempts := 0

	var diff difference

	for range maxFullAttempts {
		var err error

		got, err = r.attempt(ctx, file, prefix, limit)
		if err != nil {
			return deltaset.Result{}, err
		}

		attempts++

		if !got.counted {
			diff = difference{}

			break
		}

		diff = got.difference()
		if diff == (difference{}) || diff == last {
			break
		}

		last = diff
	}

	inconsistent := got.counted && diff != difference{}
	r.rememberDifference(file, got.counted, diff)

	if attempts > 1 {
		r.reportRereads(ctx, file, diff, attempts)
	}

	read := got.snap.read(got.items, got.counted)
	read.Attempts, read.Inconsistent = attempts, inconsistent

	if got.primary {
		read.Authority = deltaset.Primary
	}

	if got.usable {
		r.replacePending(file, prefix, got.snap, got.items)
	}

	res := set.Full(read)
	r.logState(ctx, file, res.Transitions)
	r.reportUnreadable(ctx, file, set)
	r.reportPending(ctx, file)

	if got.counted || !got.usable {
		r.reportMembers(ctx, file, set, got.usable) // a read that a writer raced is no state of the store
	}

	if !got.usable {
		r.unavailable(ctx, set, file, got.state)
	}

	return res, nil
}

// difference is the keys with no member and the members with no key of the read.
func (a *fullAttempt) difference() difference {
	scores := a.snap.scores(a.prefix)
	keys := make(map[string]struct{}, len(a.items))
	names := make([]string, 0)

	for _, item := range a.items {
		keys[item.Key] = struct{}{}

		if _, member := scores[item.Key]; !member {
			names = append(names, "k:"+item.Key)
		}
	}

	for member := range scores {
		if _, has := keys[member]; !has {
			names = append(names, "m:"+member)
		}
	}

	if len(names) == 0 {
		return difference{}
	}

	slices.Sort(names)

	sum := fnv.New64a()

	for _, name := range names {
		_, _ = sum.Write([]byte(name))
		_, _ = sum.Write([]byte{0})
	}

	return difference{count: len(names), hash: sum.Sum64()}
}

// lastingDifference is the difference the last full read of a file ended with, zero when it agreed.
func (r *Reader) lastingDifference(file string) difference {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.lasting[file]
}

// rememberDifference keeps the difference a full read ended with, or forgets it when the read agreed. A read that a
// writer raced (not counted) says nothing of the store: what was remembered stays.
func (r *Reader) rememberDifference(file string, counted bool, diff difference) {
	r.mu.Lock()
	defer r.mu.Unlock()

	switch {
	case !counted:
	case diff == difference{}:
		delete(r.lasting, file)
	default:
		r.lasting[file] = diff
	}
}

// reportRereads logs at debug level that a full read went over the file again, and how many keys and members
// disagreed in the last read; never their names.
func (r *Reader) reportRereads(ctx context.Context, file string, diff difference, attempts int) {
	logger := logctx.From(ctx)
	if !logger.Enabled(ctx, slog.LevelDebug) {
		return
	}

	logger.LogAttrs(ctx, slog.LevelDebug, msgReread,
		slog.String("store", r.name), slog.String("file", file),
		slog.Int("attempts", attempts), slog.Int("disagreeing", diff.count))
}

// attempt reads the set, the keys and the set again.
func (r *Reader) attempt(ctx context.Context, file, prefix string, limit int64) (fullAttempt, error) {
	snap, state, err := r.probeAll(ctx, file, prefix)
	if err != nil {
		return fullAttempt{}, err
	}

	usable := state == setFound && snap.present()
	if state == setFound && !usable {
		state = setMissing
	}

	keys, err := r.fullKeys(ctx, file, prefix, snap, usable)
	if err != nil {
		return fullAttempt{}, err
	}

	scores := snap.scores(prefix)

	items, err := r.items(
		ctx,
		prefix,
		keys,
		limit,
		func(key string) int64 { return scores[strings.TrimPrefix(key, prefix)] },
	)
	if err != nil {
		return fullAttempt{}, err
	}

	counted, primary := usable, snap.Primary
	if usable {
		counted, primary, err = r.unchanged(ctx, prefix, snap)
		if err != nil {
			return fullAttempt{}, err
		}
	}

	return fullAttempt{
		snap: snap, state: state, items: items, prefix: prefix, usable: usable, counted: counted, primary: primary,
	}, nil
}

// fullKeys is the keys a full read reads. A prefix with a usable sorted set reads its members (the flag keys the writer
// keeps) and the keys that the last drift scan found under the prefix with no member, so that the read costs the flags
// and the SCAN of the whole database (which may hold millions of keys that are no flags) runs once for each
// [driftScanEvery] and not at every full read. A prefix with no usable set has no index: its keys are found by a
// scan at every read.
func (r *Reader) fullKeys(
	ctx context.Context, file, prefix string, snap Snapshot, usable bool,
) ([]string, error) {
	setKey := SetKey(prefix)

	if !usable {
		keys, err := r.src.Scan(ctx, prefix)
		if err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}

		// the scan lists every key under the prefix, so what the drift scan remembered is stale: the next read
		// with a usable set scans again, and keys found here (unlisted) are not lost when the set comes back
		r.mu.Lock()
		delete(r.drift, file)
		r.mu.Unlock()

		return slices.DeleteFunc(keys, func(key string) bool { return key == setKey }), nil
	}

	keys := make([]string, 0, len(snap.Members))
	listed := make(map[string]struct{}, len(snap.Members))

	for _, member := range snap.Members {
		if strings.HasPrefix(member.Key, prefix) {
			keys = append(keys, member.Key)
			listed[member.Key] = struct{}{}
		}
	}

	unlisted, err := r.unlistedKeys(ctx, file, prefix, listed)
	if err != nil {
		return nil, err
	}

	return append(keys, unlisted...), nil
}

// unlistedKeys is the keys under the prefix that the set does not list: found by a scan when one is due, else the ones
// the last scan found that the set still does not list.
func (r *Reader) unlistedKeys(
	ctx context.Context, file, prefix string, listed map[string]struct{},
) ([]string, error) {
	r.mu.Lock()
	held, scanned := r.drift[file]
	now := r.elapsed()
	due := !scanned || now < held.at || now-held.at >= driftScanEvery
	r.mu.Unlock()

	if !due {
		return slices.DeleteFunc(slices.Clone(held.unlisted), func(key string) bool {
			_, member := listed[key]

			return member
		}), nil
	}

	found, err := r.src.Scan(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}

	setKey := SetKey(prefix)
	unlisted := slices.DeleteFunc(found, func(key string) bool {
		_, member := listed[key]

		return member || key == setKey
	})

	r.mu.Lock()
	r.drift[file] = driftState{at: now, unlisted: unlisted}
	r.mu.Unlock()

	return slices.Clone(unlisted), nil
}

// probeAll is the probe of a full read. A server that refused the probe is not asked again before the backstop
// interval has passed (its access log would fill): the file is read in full meanwhile. The state says what the set is.
func (r *Reader) probeAll(ctx context.Context, file, prefix string) (Snapshot, setState, error) {
	if r.refusedRecently(file) {
		return Snapshot{}, setRefused, nil
	}

	snap, err := r.src.Probe(ctx, prefix, AllScores)

	switch {
	case errors.Is(err, ErrRefused):
		r.markDenied(file)

		return Snapshot{}, setRefused, nil
	case errors.Is(err, ErrWrongType):
		return Snapshot{}, setWrongType, nil
	case err != nil:
		return Snapshot{}, setMissing, fmt.Errorf("probe: %w", err)
	}

	r.mu.Lock()
	delete(r.denied, file)
	r.mu.Unlock()

	return snap, setFound, nil
}

// unchanged reads the set again after the keys were read and tells whether it is the one first read: the same
// cardinality and the same members with the same scores. When it is not, a writer was at work during the read, so
// the count of this read says nothing; the next read takes it again.
// It tells also whether the node that answered was a primary both times.
func (r *Reader) unchanged(ctx context.Context, prefix string, first Snapshot) (bool, bool, error) {
	again, err := r.src.Probe(ctx, prefix, AllScores)

	switch {
	case errors.Is(err, ErrRefused), errors.Is(err, ErrWrongType):
		return false, false, nil
	case err != nil:
		return false, false, fmt.Errorf("probe: %w", err)
	}

	same := first.Count == again.Count && sameMembers(first.Members, again.Members)

	return same, first.Primary && again.Primary, nil
}

// sameMembers tells whether two lists hold the same members with the same scores, whatever the order.
func sameMembers(one, other []Member) bool {
	order := func(a, b Member) int { return strings.Compare(a.Key, b.Key) }

	return slices.Equal(slices.SortedFunc(slices.Values(one), order), slices.SortedFunc(slices.Values(other), order))
}

// markDenied notes that the server refused the probe of a file now.
func (r *Reader) markDenied(file string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.denied[file] = r.elapsed()
}

// refusedRecently tells whether the server refused the probe of a file less than a backstop interval ago.
func (r *Reader) refusedRecently(file string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	at, ok := r.denied[file]

	return ok && r.elapsed()-at < r.backstop && r.elapsed() >= at
}

// answer builds the object of a committed pass. The file is built again only when the live content changed (or when no
// file is held). The ETag is the SHA-256 of the file, as for every value of the store.
func (r *Reader) answer(
	req objectstore.GetRequest,
	set *deltaset.Set,
	res deltaset.Result,
) (objectstore.Object, error) {
	body, etag, err := r.file(req.Key, set, res.Changed, max(req.Limit, 0))
	if err != nil {
		return objectstore.Object{}, err
	}

	switch {
	case req.ETag == etag:
		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(body)) > max(req.Limit, 0):
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{Bytes: body, ETag: etag, Marker: etag}, nil
}

func (r *Reader) file(file string, set *deltaset.Set, changed bool, limit int64) ([]byte, string, error) {
	r.mu.Lock()
	held, ok := r.cache[file]
	r.mu.Unlock()

	if ok && !changed && held.owner == set {
		return held.body, held.etag, nil
	}

	body, err := document(set.Live(), limit)
	if err != nil {
		r.mu.Lock()
		if r.group.Current(file) == set {
			delete(r.cache, file)
		}
		r.mu.Unlock()

		if errors.Is(err, objectstore.ErrTooLarge) {
			return nil, "", objectstore.ErrTooLarge
		}

		return nil, "", err
	}

	held = assembled{owner: set, body: body, etag: storekit.ValueHash(body)}

	r.mu.Lock()
	if r.group.Current(file) == set {
		r.cache[file] = held
	}
	r.mu.Unlock()

	return held.body, held.etag, nil
}
