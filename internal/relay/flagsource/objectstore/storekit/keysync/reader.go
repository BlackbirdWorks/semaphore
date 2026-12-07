package keysync

import (
	"context"
	"errors"
	"fmt"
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

// Source is what a [Reader] needs of the client of a store. Every error it returns is the final result of the store
// (already classified), except [ErrRefused].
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

// assembled is the last flag file the reader built for a file.
type assembled struct {
	etag string
	body []byte
}

// Reader reads the flag files of a store from a [Source], one flag for each key under a prefix, and only what changed
// when the prefix has its sorted set. It holds the state of every file in a [deltaset.Group].
type Reader struct {
	src     Source
	group   *deltaset.Group
	cache   map[string]assembled
	bad     map[string]map[string]struct{}
	broken  storekit.LeftOut
	name    string
	overlap time.Duration
	mu      sync.Mutex
}

// NewReader makes the reader of a store called name (in the lines it logs). The sets run in [deltaset.CountMode]:
// the mode of timing is not the caller's.
func NewReader(name string, src Source, timing deltaset.Config) (*Reader, error) {
	timing.Mode = deltaset.CountMode

	group, err := deltaset.NewGroup(timing)
	if err != nil {
		return nil, fmt.Errorf("%s store: %w", name, err)
	}

	return &Reader{
		src: src, group: group, name: name, overlap: timing.WithDefaults().Overlap,
		cache: map[string]assembled{}, bad: map[string]map[string]struct{}{},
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

	for file := range r.bad {
		if !slices.Contains(files, file) {
			delete(r.bad, file)
		}
	}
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
// by the full read in the same pass, and so is a delta whose sorted set is gone or refused.
func (r *Reader) read(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	plan := set.Plan()

	if !plan.Full {
		snap, err := r.src.Probe(ctx, prefix, plan.Since)

		switch {
		case errors.Is(err, ErrRefused):
			r.logState(ctx, file, set.MarkDeltaUnavailable().Transitions, setRefused)
		case err != nil:
			return deltaset.Result{}, fmt.Errorf("probe: %w", err)
		case !snap.Present():
			r.logState(ctx, file, set.MarkDeltaUnavailable().Transitions, setMissing)
		default:
			items, readErr := r.deltaItems(ctx, set, prefix, snap, limit)
			if readErr != nil {
				return deltaset.Result{}, readErr
			}

			res := set.Delta(snap.Read(items, true))
			if res.Outcome == deltaset.Committed {
				r.logState(ctx, file, res.Transitions, setFound)
				r.reportUnreadable(ctx, file, items, false)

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
	want := snap.Wanted(prefix, r.overlap, set.Held)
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

		def, err := Definition(value)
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
// only gives the update times (a key with no member has none) and the count. A set that is absent or refused leaves
// the file read in full at every pass.
func (r *Reader) fullRead(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	snap, err := r.src.Probe(ctx, prefix, AllScores)
	denied := errors.Is(err, ErrRefused)

	if err != nil && !denied {
		return deltaset.Result{}, fmt.Errorf("probe: %w", err)
	}

	usable := err == nil && snap.Present()

	keys, err := r.src.Scan(ctx, prefix)
	if err != nil {
		return deltaset.Result{}, fmt.Errorf("scan: %w", err)
	}

	setKey := SetKey(prefix)
	keys = slices.DeleteFunc(keys, func(key string) bool { return key == setKey })
	scores := snap.Scores(prefix)

	items, err := r.items(
		ctx,
		prefix,
		keys,
		limit,
		func(key string) int64 { return scores[strings.TrimPrefix(key, prefix)] },
	)
	if err != nil {
		return deltaset.Result{}, err
	}

	res := set.Full(snap.Read(items, usable))
	r.logState(ctx, file, res.Transitions, setFound)
	r.reportUnreadable(ctx, file, items, true)

	if !usable {
		state := setMissing
		if denied {
			state = setRefused
		}

		r.logState(ctx, file, set.MarkDeltaUnavailable().Transitions, state)
	}

	return res, nil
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
	if ok && !changed {
		return held.body, held.etag, nil
	}

	body, err := Document(set.Live(), limit)
	if err != nil {
		delete(r.cache, file)

		if errors.Is(err, objectstore.ErrTooLarge) {
			return nil, "", fmt.Errorf("%w", objectstore.ErrTooLarge)
		}

		return nil, "", err
	}

	held = assembled{body: body, etag: storekit.ValueHash(body)}
	r.cache[file] = held

	return held.body, held.etag, nil
}
