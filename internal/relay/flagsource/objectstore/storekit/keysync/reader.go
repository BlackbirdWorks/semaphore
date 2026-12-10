package keysync

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// AllScores asks [Source.Probe] for every member of the set.
const AllScores = -1

// ErrRefused is the cause of a probe that the server refused (the ACL of the user lacks one of its commands): the file
// is then read in full at every pass, as before the sorted set.
var ErrRefused = errors.New("the sorted set cannot be read")

// ErrWrongType is the cause of a probe that found a key that is no sorted set where the set of the prefix belongs (a
// string named <prefix>:updated, for example a flag once called ":updated"): there is no usable set, and the file is
// read in full at every pass, as before the sorted set.
var ErrWrongType = errors.New("the key of the sorted set holds another kind of value")

// backstopEvery is how often a full read is due when the config gives no interval. These stores read the whole file at
// every pass before the sorted set, so the 10 minutes still save nearly every read; and a change that the set cannot
// show (a key evicted, expired or deleted with its member left, a writer that stopped between its two commands, a
// writer clock more than the overlap behind) is seen at the next full read, so this is also the bound of that
// staleness.
const backstopEvery = 10 * time.Minute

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
	// probe of a file; noMember tells that the warning about keys with no member was given.
	why      map[string]setState
	denied   map[string]time.Duration
	noMember map[string]bool
	elapsed  func() time.Duration
	name     string
	overlap  time.Duration
	backstop time.Duration
	mu       sync.Mutex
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
		why: map[string]setState{}, denied: map[string]time.Duration{}, noMember: map[string]bool{},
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
		return objectstore.Object{}, fmt.Errorf("%w", err)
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
			items, readErr := r.deltaItems(ctx, set, prefix, snap, limit)
			if readErr != nil {
				return deltaset.Result{}, readErr
			}

			res := set.Delta(snap.read(items, true))
			if res.Outcome == deltaset.Committed {
				r.logState(ctx, file, res.Transitions)
				r.reportUnreadable(ctx, file, set)
				r.reportMembers(ctx, file, set, true)

				return res, nil
			}
		}
	}

	return r.fullRead(ctx, set, file, prefix, limit)
}

// deltaItems reads the keys of the members that the delta wants. A member whose key is gone, or holds no string, is no
// item: the keys are the truth, and the count says when they differ from the members.
func (r *Reader) deltaItems(
	ctx context.Context, set *deltaset.Set, prefix string, snap Snapshot, limit int64,
) ([]deltaset.Item, error) {
	want := snap.wanted(prefix, r.overlap, set.Held)
	keys := make([]string, 0, len(want))
	scores := make(map[string]int64, len(want))

	for _, member := range want {
		keys = append(keys, member.Key)
		scores[member.Key] = member.Score
	}

	return r.items(ctx, prefix, keys, limit, func(key string) int64 { return scores[key] })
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
func (r *Reader) fullRead(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	var got fullAttempt

	for range maxFullAttempts {
		var err error

		got, err = r.attempt(ctx, file, prefix, limit)
		if err != nil {
			return deltaset.Result{}, err
		}

		if !got.counted || got.agrees() {
			break
		}
	}

	res := set.Full(got.snap.read(got.items, got.counted))
	r.logState(ctx, file, res.Transitions)
	r.reportUnreadable(ctx, file, set)

	if got.counted || !got.usable {
		r.reportMembers(ctx, file, set, got.usable) // a read that a writer raced is no state of the store
	}

	if !got.usable {
		r.unavailable(ctx, set, file, got.state)
	}

	return res, nil
}

// maxFullAttempts bounds the reads of one full read: a read whose keys differ from the members of a set that did not
// change is read again, as a flag that lived and died between the two reads of the set shows as a key with no member.
const maxFullAttempts = 3

// fullAttempt is one read of every key under a prefix, with the set read before it.
type fullAttempt struct {
	items  []deltaset.Item
	prefix string
	snap   Snapshot
	state  setState
	// usable tells that the set is there; counted that it was the same after the keys were read.
	usable  bool
	counted bool
}

// agrees tells whether the keys read are the members of the set under the prefix.
func (a *fullAttempt) agrees() bool {
	scores := a.snap.scores(a.prefix)
	if len(scores) != len(a.items) {
		return false
	}

	for _, item := range a.items {
		if _, member := scores[item.Key]; !member {
			return false
		}
	}

	return true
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

	keys, err := r.src.Scan(ctx, prefix)
	if err != nil {
		return fullAttempt{}, fmt.Errorf("scan: %w", err)
	}

	setKey := SetKey(prefix)
	keys = slices.DeleteFunc(keys, func(key string) bool { return key == setKey })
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

	counted := usable
	if usable {
		counted, err = r.unchanged(ctx, prefix, snap)
		if err != nil {
			return fullAttempt{}, err
		}
	}

	return fullAttempt{snap: snap, state: state, items: items, prefix: prefix, usable: usable, counted: counted}, nil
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
func (r *Reader) unchanged(ctx context.Context, prefix string, first Snapshot) (bool, error) {
	again, err := r.src.Probe(ctx, prefix, AllScores)

	switch {
	case errors.Is(err, ErrRefused), errors.Is(err, ErrWrongType):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("probe: %w", err)
	}

	return first.Count == again.Count && sameMembers(first.Members, again.Members), nil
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
	defer r.mu.Unlock()

	held, ok := r.cache[file]
	if ok && !changed && held.owner == set {
		return held.body, held.etag, nil
	}

	body, err := document(set.Live(), limit)
	if err != nil {
		delete(r.cache, file)

		if errors.Is(err, objectstore.ErrTooLarge) {
			return nil, "", fmt.Errorf("%w", objectstore.ErrTooLarge)
		}

		return nil, "", err
	}

	held = assembled{owner: set, body: body, etag: storekit.ValueHash(body)}
	r.cache[file] = held

	return held.body, held.etag, nil
}
