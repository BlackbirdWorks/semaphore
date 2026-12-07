package mongostore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
)

// assembled is the last flag file the store built for a file.
type assembled struct {
	etag string
	body []byte
}

// readOutcome is what a read gave the pass: the result of the set and, after a full read, what it left out.
type readOutcome struct {
	full *harvest
	res  deltaset.Result
}

// Stats is the state of the files the store holds, sorted by file: passes, items applied, the high water mark, whether
// the clock of the server was supplied, and whether the collection lacks what a delta needs (deltaUnavailable).
func (s *Store) Stats() []deltaset.KeyStats { return s.group.Stats() }

// Retain keeps the state of the files of the keys and drops the state of every other file: its set and the file it
// built, so that a file that leaves the configuration is not held (or shown by Stats) for good, and one that comes
// back starts with a full read. A key that is no key of a file is ignored. A read of a dropped file that is in flight
// finishes on the state it holds, which nothing refers to afterwards.
func (s *Store) Retain(keys []string) {
	files := make([]string, 0, len(keys))

	for _, key := range keys {
		name, ok := s.CollectionOf(key)
		if ok {
			files = append(files, name)
		}
	}

	s.group.Retain(files)

	s.mu.Lock()
	defer s.mu.Unlock()

	keep := func(file string) bool { return slices.Contains(files, file) }

	for file := range s.cache {
		if !keep(file) {
			delete(s.cache, file)
		}
	}

	for file := range s.unreadable {
		if !keep(file) {
			delete(s.unreadable, file)
		}
	}

	for file := range s.clocks {
		if !keep(file) {
			delete(s.clocks, file)
		}
	}

	for file := range s.modes {
		if !keep(file) {
			delete(s.modes, file)
		}
	}

	for file := range s.suspect {
		if !keep(file) {
			delete(s.suspect, file)
		}
	}
}

// Get implements [objectstore.ObjectStore]. The answer is the flag file of the collection.
//
//   - The ETag is the SHA-256 of that document, so an unchanged collection is [objectstore.ErrNotModified]. The
//     document is rebuilt with its names in order: documents that differ only in the order of their fields, or in
//     the order they are read, give the same ETag.
//   - Modified is the largest update time of the documents when they have an updatedAt, and the zero time when they
//     have none: MongoDB keeps no modification time for a collection, and the time of a replica would differ between
//     readers.
//   - A collection that does not exist is [objectstore.ErrNotFound]; one that exists and holds no document is the
//     empty flag set.
//   - A collection whose documents all have a BSON Date in updatedAt is read in full on the first pass, at every
//     backstop interval and after a count that disagrees; the other passes read the documents changed since the sync
//     mark less the overlap, with the number of flags of the collection and the clock of the server, in ONE aggregate
//     (one snapshot). Any other collection is read in full at every pass with one find, as before, and one INFO line
//     says so.
//   - A document whose definition JSON cannot hold keeps the definition held for its flag name (it is absent when none
//     is held); a document without a string flag field is left out.
//   - A failed read leaves the state of the file as it was, and a read whose context ends is a failed read, never a
//     file with no flags.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	collection, ok := s.CollectionOf(req.Key)
	if !ok {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // a collection keeps no versions
	}

	s.serve(collection)

	ctx, cancel := context.WithTimeout(logctx.With(ctx, s.logger), s.timeout)
	defer cancel()

	if s.direct {
		// a direct connection reads the one server it names, whatever its role: a secondary can lag
		err := mongoclient.RequirePrimary(ctx, s.database)
		if err != nil {
			return objectstore.Object{}, classify(ctx, err)
		}
	}

	var obj objectstore.Object

	err := s.group.Pass(ctx, collection, func(set *deltaset.Set) error {
		var passErr error

		obj, passErr = s.pass(ctx, set, collection, req)

		return passErr
	})
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return objectstore.Object{}, fmt.Errorf("%w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("%w", err)
	}

	return obj, nil
}

// pass is one pass of one file: the read the plan asks for, then the answer.
func (s *Store) pass(
	ctx context.Context, set *deltaset.Set, collection string, req objectstore.GetRequest,
) (objectstore.Object, error) {
	limit := max(req.Limit, 0)

	read, err := s.read(ctx, set, collection, limit)
	if err != nil {
		return objectstore.Object{}, err
	}

	body, etag, err := s.file(collection, set, read.res.Changed)
	if err != nil {
		return objectstore.Object{}, err
	}

	switch {
	case req.ETag == etag:
		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(body)) > limit:
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	if read.full != nil {
		read.full.report(ctx, s.name, collection)
	}

	// the cache keeps its own bytes: the caller owns what it is given
	return objectstore.Object{Bytes: bytes.Clone(body), ETag: etag, Modified: set.Modified()}, nil
}

// read does the read the plan says and commits it. A delta that the set refuses (the count disagrees) or that the
// server cannot answer for its size is followed by the full read in the same pass. A collection that cannot give a
// delta is read in full by the plain find.
func (s *Store) read(ctx context.Context, set *deltaset.Set, collection string, limit int64) (readOutcome, error) {
	if s.mode(collection) == modeReady && !s.suspected(collection) {
		plan := set.Plan()
		if !plan.Full {
			res, done, err := s.delta(ctx, set, collection, collection, limit, time.UnixMilli(plan.Since).UTC())
			if err != nil || done {
				return readOutcome{res: res}, err
			}
		}
	}

	return s.full(ctx, set, collection, limit)
}

func (s *Store) mode(file string) readMode {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.modes[file]
}

// full reads the whole file with the update times and commits it. It looks at the documents against the held ones: a
// document whose definition changed while its update time did not shows that the writers do not keep the field
// current.
func (s *Store) full(ctx context.Context, set *deltaset.Set, collection string, limit int64) (readOutcome, error) {
	got, err := s.find(ctx, collection, limit)
	if err != nil {
		return readOutcome{}, err
	}

	mode := modeOf(got)

	if mode == modeReady {
		// the clock is asked after the documents: a later clock only makes the check of a future update time more lenient
		got.now, got.hasNow = s.serverNow(ctx, collection)
	}

	if mode == modeLegacy || mode == modePartial {
		set.MarkDeltaUnavailable()
	}

	stale := stampsStale(set, got, s.staleBefore(collection))
	next := s.nextUnreadable(collection, got, true)
	got.count, got.counted = len(got.items), true
	agree(set, got, next)

	res := set.Full(got.readOf())

	s.keepUnreadable(collection, next)

	if got.hasNow {
		s.keepClock(collection, got.now)
	}

	s.settleStale(ctx, set, collection, stale)
	s.settleMode(ctx, collection, mode, got)

	return readOutcome{res: res, full: got}, nil
}

// find reads every document of the collection, sorted by _id, in the one consistent view the server gives that
// command. A change while the batches are read can tear the answer; the next pass reads the new state.
func (s *Store) find(ctx context.Context, collection string, limit int64) (*harvest, error) {
	cursor, err := s.database.Collection(collection).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: idField, Value: 1}}))
	if err != nil {
		return nil, classify(ctx, err)
	}

	defer func() { _ = cursor.Close(ctx) }()

	got := newHarvest()

	for cursor.Next(ctx) {
		err = got.add(cursor.Current, limit)
		if err != nil {
			return nil, err
		}
	}

	err = cursor.Err()
	if err != nil {
		return nil, classify(ctx, err)
	}

	if got.documents == 0 {
		exists, existsErr := s.exists(ctx, collection)
		if existsErr != nil {
			return nil, existsErr
		}

		if !exists {
			return nil, objectstore.ErrNotFound
		}
	}

	return got, nil
}

// exists tells whether the collection exists. It is asked for an empty answer only: the find answers the same for an
// empty collection and for one that is not there. With authorizedCollections the answer needs no privilege other than
// the one on the collection.
func (s *Store) exists(ctx context.Context, collection string) (bool, error) {
	names, err := s.database.ListCollectionNames(ctx, bson.D{{Key: "name", Value: collection}},
		options.ListCollections().SetAuthorizedCollections(true))
	if err != nil {
		return false, classify(ctx, err)
	}

	return len(names) > 0, nil
}

// file builds the flag file of the held items. The file is built again only when the live content changed (or when no
// file is held: the first pass, or after a file that was refused for its size).
func (s *Store) file(file string, set *deltaset.Set, changed bool) ([]byte, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	held, ok := s.cache[file]
	if ok && !changed {
		return held.body, held.etag, nil
	}

	flags := storekit.NewFlagFile(math.MaxInt64)

	for _, item := range set.Live() {
		err := flags.Put(item.Key, item.Definition)
		if err != nil {
			delete(s.cache, file)

			return nil, "", fmt.Errorf("mongodb flag file: %w", err)
		}
	}

	body, err := flags.Marshal()
	if err != nil {
		delete(s.cache, file)

		return nil, "", &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	sum := sha256.Sum256(body)
	held = assembled{body: body, etag: hex.EncodeToString(sum[:])}
	s.cache[file] = held

	return held.body, held.etag, nil
}
