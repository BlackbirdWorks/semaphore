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

// Stats is the state of the files the store reads incrementally, sorted by file: passes, items applied, the high water
// mark, whether the clock of the server was supplied, and whether the collection is read in full at every pass
// (deltaUnavailable: a document has no Date updatedAt, two documents have one name, the update times are not kept
// current, the index is gone: the Cause says which). A collection that never opted in with the index is not listed: it
// is read as before the feature.
func (s *Store) Stats() []deltaset.KeyStats {
	all := s.group.Stats()

	s.mu.Lock()
	defer s.mu.Unlock()

	listed := all[:0]

	for i := range all {
		state := s.files[all[i].Key]
		if state == nil {
			continue
		}

		shown := state.shown.Load()
		if shown == nil || !shown.listed {
			continue
		}

		all[i].Cause = shown.cause
		listed = append(listed, all[i])
	}

	return listed
}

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

	for file := range s.files {
		if !slices.Contains(files, file) {
			delete(s.files, file)
		}
	}

	shrunk := false

	for file := range s.served {
		if !slices.Contains(files, file) {
			delete(s.served, file)

			shrunk = true
		}
	}

	s.mu.Unlock()

	if shrunk {
		// Restart active change streams so dropped collections stop matching and nudging.
		select {
		case s.grown <- struct{}{}:
		default:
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
			return objectstore.Object{}, fmt.Errorf("read document: %w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("read document: %w", err)
	}

	return obj, nil
}

// pass is one pass of one file: the read the plan asks for, then the answer.
func (s *Store) pass(
	ctx context.Context, set *deltaset.Set, collection string, req objectstore.GetRequest,
) (objectstore.Object, error) {
	limit := max(req.Limit, 0)
	state := s.bind(collection, set)

	read, err := s.read(ctx, set, state, collection, limit)
	if err != nil {
		return objectstore.Object{}, err
	}

	body, etag, err := buildFile(state, set, read.res.Changed)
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

// read does the read the plan says and commits it. The opt-in is asked of the server by the delta statement itself: a
// server that refuses its hint has no index of the name, and the collection is read as before the feature, by the
// plain find. That refusal is asked again only once in a backstop interval. A delta that the set refuses (the count
// disagrees) or that the server cannot answer for its size is followed by the full read in the same pass.
func (s *Store) read(
	ctx context.Context, set *deltaset.Set, state *fileState, collection string, limit int64,
) (readOutcome, error) {
	var answer *harvest

	// a file known to be opted in asks at every pass until its statement has failed failuresBeforeBackoff times in a
	// row; a file of unknown mode asks at every pass until the statement has answered about the index or has failed
	// that often; after that, and for a file known not to be opted in, the question is asked once in a backstop interval
	ready := state.mode == modeReady && state.failures < failuresBeforeBackoff

	if ready || !state.tried || s.elapsed()-state.asked >= s.backstop {
		got, err := s.ask(ctx, set, state, collection, limit)
		if err != nil || got.done {
			return readOutcome{res: got.res}, err
		}

		answer = got.answer
	}

	return s.full(ctx, set, state, collection, limit, answer)
}

// ask puts the question of the opt-in to the server: the delta when the plan allows one, else the probe. A delta that
// the server refused for the hint has just answered the question: not opted in.
func (s *Store) ask(
	ctx context.Context, set *deltaset.Set, state *fileState, collection string, limit int64,
) (attempt, error) {
	var got attempt

	plan, tried := set.Plan(), false

	if state.mode == modeReady && !plan.Full && !state.suspected && state.reason == reasonNone {
		var err error

		got, err = s.delta(ctx, set, state, collection, limit, time.UnixMilli(plan.Since).UTC())
		if err != nil || got.done {
			return got, err
		}

		if got.failed {
			return got, nil
		}

		tried = true
	}

	if got.answer == nil && (state.mode != modeLegacy || !tried) {
		answer, err := s.probe(ctx, state, collection, limit)
		if err != nil && !errors.Is(err, errNoAnswer) {
			return attempt{}, err
		}

		got.answer = answer
	}

	return got, nil
}

// probe asks the server whether the collection opted in: the delta statement with a time nothing is newer than. It
// gives the clock of the server and the three counts, and no document. It returns [errNoAnswer] when the statement
// gave none: a refused hint is the answer "not opted in", and so is a refused permission. Any other failure says
// nothing about the index and leaves the mode as it was (see probeFailed): the read that follows tells whether the
// server answers at all.
func (s *Store) probe(ctx context.Context, state *fileState, collection string, limit int64) (*harvest, error) {
	got, err := s.snapshot(ctx, collection, limit, farFuture())
	if err != nil && ctx.Err() != nil {
		return nil, classify(ctx, err)
	}

	// a refused permission says "not opted in" of a file of unknown mode; of a file known to be opted in it is a failure
	noRight := mongoclient.Refused(err) && state.mode != modeReady

	if err != nil && !indexRefused(err) && !noRight && !statementRefused(err) && !facetTooLarge(err) {
		s.probeFailed(ctx, state, collection, err)

		return nil, errNoAnswer
	}

	state.tried, state.asked = true, s.elapsed()

	if s.settleProbe(ctx, state, collection, err, noRight) {
		return got, nil
	}

	return nil, errNoAnswer
}

// settleProbe takes the answer of the probe into the state of the file. It tells whether the statement gave the count.
func (s *Store) settleProbe(ctx context.Context, state *fileState, collection string, err error, noRight bool) bool {
	switch {
	case indexRefused(err), noRight: // no index, or no right to aggregate: read as before
		s.settleIndexGone(ctx, state, collection)
	case statementRefused(err):
		state.failures, state.failing = 0, false
		s.settleRefused(ctx, state, collection, true)

		if state.mode == 0 {
			s.settleMode(ctx, state, collection, modeLegacy) // read in full, until the next question
		}
	case facetTooLarge(err):
		s.settleAnswered(ctx, state, collection)
		s.settleMode(ctx, state, collection, modeReady) // the hint was accepted: the index exists
	default:
		s.settleAnswered(ctx, state, collection)
		s.settleRefused(ctx, state, collection, false)
		s.settleMode(ctx, state, collection, modeReady)

		return true
	}

	return false
}

// full reads the whole file with the update times and commits it. It looks at the documents against the held ones: a
// document whose definition changed while its update time did not move forward shows that the writers do not keep the
// field current. A collection that did not opt in is read as before: the update time is not read.
func (s *Store) full(
	ctx context.Context, set *deltaset.Set, state *fileState, collection string, limit int64, answer *harvest,
) (readOutcome, error) {
	opted := state.mode == modeReady

	got, err := s.find(ctx, collection, limit, opted)
	if err != nil {
		return readOutcome{}, err
	}

	if answer != nil && answer.hasNow {
		got.now, got.hasNow = answer.now, true
	}

	next := nextUnreadable(state, got, true)
	got.count, got.counted = len(got.items), true
	agree(set, got, next)

	why := reasonNone

	switch {
	case !opted:
		set.MarkDeltaUnavailable()
	case got.bare > 0:
		why = reasonBare
	case got.duplicated():
		why = reasonDuplicate
	}

	if why != reasonNone {
		set.MarkDeltaUnavailable()
	}

	stale := opted && stampsStale(set, got, s.staleBefore(state))
	res := set.Full(got.readOf())

	state.unreadable = next

	if got.hasNow {
		state.clock, state.hasClock = got.now, true
	}

	if opted {
		s.settleReason(ctx, state, collection, why, max(got.bare, got.named()-len(got.items)))
		s.settleStale(ctx, set, state, collection, stale)
	}

	return readOutcome{res: res, full: got}, nil
}

// find reads every document of the collection, sorted by _id, in the one consistent view the server gives that
// command. A change while the batches are read can tear the answer; the next pass reads the new state. strip is true
// for a collection that opted in: the Date updatedAt is read as the update time.
func (s *Store) find(ctx context.Context, collection string, limit int64, strip bool) (*harvest, error) {
	cursor, err := s.database.Collection(collection).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: idField, Value: 1}}))
	if err != nil {
		return nil, classify(ctx, err)
	}

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer closeCancel()

		//nolint:errcheck // best-effort cursor/stream close on return
		_ = cursor.Close(closeCtx)
	}()

	got := newHarvest(strip)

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

// buildFile builds the flag file of the held items. The file is built again only when the live content changed (or
// when no file is held: the first pass, or after a file that was refused for its size).
func buildFile(state *fileState, set *deltaset.Set, changed bool) ([]byte, string, error) {
	held := state.cache
	if held.body != nil && !changed {
		return held.body, held.etag, nil
	}

	flags := storekit.NewFlagFile(math.MaxInt64)

	for _, item := range set.Live() {
		err := flags.Put(item.Key, item.Definition)
		if err != nil {
			state.cache = assembled{}

			return nil, "", fmt.Errorf("mongodb flag file: %w", err)
		}
	}

	body, err := flags.Marshal()
	if err != nil {
		state.cache = assembled{}

		return nil, "", &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	sum := sha256.Sum256(body)
	held = assembled{body: body, etag: hex.EncodeToString(sum[:])}
	state.cache = held

	return held.body, held.etag, nil
}
