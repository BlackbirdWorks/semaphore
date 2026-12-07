package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// assembled is the last flag file the store built for a file.
type assembled struct {
	etag string
	body []byte
}

// Stats is the state of the flag files the store holds, sorted by file: passes, items applied, whether the store clock
// was supplied, and whether the files are read in full at every pass (no sorted set, or its commands refused).
func (s *Store) Stats() []deltaset.KeyStats { return s.group.Stats() }

// Retain keeps the state of the flag files of the keys and drops the state of every other file, so that a file that
// leaves the configuration is not held for good, and one that comes back starts with a full read. A key that is no
// flag file is ignored.
func (s *Store) Retain(keys []string) {
	files := make([]string, 0, len(keys))

	for _, key := range keys {
		if _, virtual := s.virtual[key]; virtual {
			files = append(files, key)
		}
	}

	s.group.Retain(files)

	s.mu.Lock()
	defer s.mu.Unlock()

	for file := range s.cache {
		if !slices.Contains(files, file) {
			delete(s.cache, file)
		}
	}
}

// virtualFile is one Get of a flag file: the read the plan asks for, then the answer.
func (s *Store) virtualFile(
	ctx context.Context,
	req objectstore.GetRequest,
	prefix string,
) (objectstore.Object, error) {
	var obj objectstore.Object

	err := s.group.Pass(ctx, req.Key, func(set *deltaset.Set) error {
		res, err := s.read(ctx, set, req.Key, prefix, max(req.Limit, 0))
		if err != nil {
			return err
		}

		obj, err = s.answer(req, set, res)

		return err
	})
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return objectstore.Object{}, classify(ctx, err)
		}

		return objectstore.Object{}, fmt.Errorf("%w", err)
	}

	return obj, nil
}

// read does the read that the plan says and commits it. A delta that the set refuses (the count differs) is followed
// by the full read in the same pass, and so is a delta whose sorted set is gone or refused.
func (s *Store) read(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	plan := set.Plan()

	if !plan.Full {
		snap, err := s.probe(ctx, prefix, plan.Since)

		switch {
		case errors.Is(err, errProbeRefused):
			logSetState(ctx, file, set.MarkDeltaUnavailable().Transitions, setRefused)
		case err != nil:
			return deltaset.Result{}, err
		case !snap.Present():
			logSetState(ctx, file, set.MarkDeltaUnavailable().Transitions, setMissing)
		default:
			items, readErr := s.deltaItems(ctx, set, prefix, snap, limit)
			if readErr != nil {
				return deltaset.Result{}, readErr
			}

			res := set.Delta(snap.Read(items, true))
			if res.Outcome == deltaset.Committed {
				logSetState(ctx, file, res.Transitions, setFound)

				return res, nil
			}
		}
	}

	return s.fullRead(ctx, set, file, prefix, limit)
}

// deltaItems reads the keys of the members that the delta wants. A member whose key is gone, or holds no string, is no
// item: the keys are the truth, and the count says when they differ from the members.
func (s *Store) deltaItems(
	ctx context.Context, set *deltaset.Set, prefix string, snap keysync.Snapshot, limit int64,
) ([]deltaset.Item, error) {
	want := snap.Wanted(prefix, s.overlap, set.Held)
	keys := make([]string, 0, len(want))
	scores := make(map[string]int64, len(want))

	for _, member := range want {
		keys = append(keys, member.Key)
		scores[member.Key] = member.Score
	}

	return s.items(ctx, prefix, keys, limit, func(key string) int64 { return scores[key] })
}

// items reads the values of keys under prefix as items; updated gives the update time of a key.
func (s *Store) items(
	ctx context.Context, prefix string, keys []string, limit int64, updated func(key string) int64,
) ([]deltaset.Item, error) {
	items := make([]deltaset.Item, 0, len(keys))

	err := s.values(ctx, keys, limit, func(key string, value []byte) error {
		def, err := keysync.Definition(value)
		if err != nil {
			return errNotJSON()
		}

		items = append(items, deltaset.Item{
			Key: strings.TrimPrefix(key, prefix), Definition: def, Updated: updated(key),
		})

		return nil
	})
	if err != nil {
		return nil, err
	}

	return items, nil
}

// fullRead reads every key under the prefix: the keys are the truth for what exists and what it holds, the sorted set
// only gives the update times (a key with no member has none) and the count. A set that is absent or refused leaves
// the file read in full at every pass.
func (s *Store) fullRead(
	ctx context.Context, set *deltaset.Set, file, prefix string, limit int64,
) (deltaset.Result, error) {
	snap, err := s.probe(ctx, prefix, allScores)
	denied := errors.Is(err, errProbeRefused)

	if err != nil && !denied {
		return deltaset.Result{}, err
	}

	usable := err == nil && snap.Present()

	keys, err := s.scan(ctx, prefix)
	if err != nil {
		return deltaset.Result{}, err
	}

	setKey := keysync.SetKey(prefix)
	keys = slices.DeleteFunc(keys, func(key string) bool { return key == setKey })
	scores := snap.Scores(prefix)

	items, err := s.items(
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
	logSetState(ctx, file, res.Transitions, setFound)

	if !usable {
		state := setMissing
		if denied {
			state = setRefused
		}

		logSetState(ctx, file, set.MarkDeltaUnavailable().Transitions, state)
	}

	return res, nil
}

// answer builds the object of a committed pass. The file is built again only when the live content changed (or when no
// file is held). The ETag is the SHA-256 of the file, as for every value of the store.
func (s *Store) answer(req objectstore.GetRequest, set *deltaset.Set, res deltaset.Result) (objectstore.Object, error) {
	body, etag, err := s.file(req.Key, set, res.Changed, max(req.Limit, 0))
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

func (s *Store) file(file string, set *deltaset.Set, changed bool, limit int64) ([]byte, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	held, ok := s.cache[file]
	if ok && !changed {
		return held.body, held.etag, nil
	}

	body, err := keysync.Document(set.Live(), limit)
	if err != nil {
		delete(s.cache, file)

		if errors.Is(err, objectstore.ErrTooLarge) {
			return nil, "", fmt.Errorf("%w", objectstore.ErrTooLarge)
		}

		return nil, "", errNotJSON()
	}

	held = assembled{body: body, etag: storekit.ValueHash(body)}
	s.cache[file] = held

	return held.body, held.etag, nil
}
