package mongostore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// defaultBackstop is the interval of the full read when the setting gives none. It bounds what a delta cannot see: a
// write that kept its update time, a write whose update time lies before the mark, a restore that brings back older
// update times, and a document that a writer stamped with a clock that is far behind.
const defaultBackstop = 10 * time.Minute

// The cadence of a statement that fails with an error that says nothing about the index (a network error, a server
// that is not the primary, a refused permission on a file known to be opted in, any other server error).
const (
	// failuresBeforeWarn is the number of consecutive failed statements of a file known to be opted in after which the
	// state is logged (one WARN) and shown in /info: one failed statement followed by an answer is no change of state.
	failuresBeforeWarn = 2
	// failuresBeforeBackoff is the number of consecutive failed statements after which the statement is asked once in a
	// backstop interval instead of at every pass. Before it, the next pass asks again.
	failuresBeforeBackoff = 3
)

// updatedIndex is the name of the index that opts a collection in to incremental reads: an index on {updatedAt: 1}
// that the operator creates. The delta statement names it as its hint, so a server without it refuses the statement.
const updatedIndex = "semaphore_updated_at"

const (
	stageMatch     = "$match"
	stageGroup     = "$group"
	operatorSum    = "$sum"
	fieldUnstamped = "unstamped"
	fieldDocs      = "docs"
	stageProject   = "$project"
)

// The error codes the delta statement is refused with.
const (
	// msgNoIndex is the stable part of the message of the server for a hint that names no index (verified on mongo:9).
	msgNoIndex = "hint provided does not correspond to an existing index"
	// codeBadValue: the hint names no index (the collection did not opt in, or the index was dropped).
	codeBadValue = 2
	// codeNotReplicaSet: the read concern snapshot on a server that is no replica set member.
	codeNotReplicaSet = 123
	// codeGroupMemory: the $group of the count is over its memory limit.
	codeGroupMemory = 292
	// codeMemoryLimit: an accumulator of the count is over its memory limit and does not spill.
	codeMemoryLimit = 146
	// codeBSONObjectTooLarge and codeFacetTooLarge: a document of the answer is over the limit of 16 MiB.
	codeBSONObjectTooLarge = 10334
	codeFacetTooLarge      = 4031700
)

// answerMarker is the field that tells the count document from the documents that changed.
const answerMarker = "semaphoreCount"

// The two fields the count sub-pipeline computes from flag and updatedAt before anything else, so that an index that
// holds both keys answers it without reading a document.
const (
	markName    = "isName"
	markStamped = "isStamped"
)

const (
	// modeLegacy: the collection did not opt in (no index of the name): one find at every pass, as before the feature.
	// The zero value of readMode is "not asked yet".
	modeLegacy readMode = iota + 1
	// modeReady: the collection opted in: a pass reads the documents changed since the sync mark.
	modeReady
)

const (
	reasonNone reason = iota
	// reasonBare: a document with a flag has no Date updatedAt.
	reasonBare
	// reasonDuplicate: two documents have one flag name.
	reasonDuplicate
)

// errNoAnswer is what [Store.probe] returns when the statement gave no count: the caller reads without one.
var errNoAnswer = errors.New("mongostore: the statement gave no answer")

// readMode is what the store knows of the opt-in of a collection.
type readMode int

// reason is why an opted in collection is read in full at every pass.
type reason int

// attempt is what a try at the delta statement leaves for the pass: the committed result (done), or the answer the
// statement gave before the full read that follows it.
type attempt struct {
	answer *harvest
	res    deltaset.Result
	done   bool
	// failed is true when the statement failed and the plain find of the pass serves: no probe follows it.
	failed bool
}

// farFuture is the "since" of a probe: no document changed after it, so the answer holds only the count document.
func farFuture() time.Time { return time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC) }

// deltaPipeline is the statement of an incremental read: ONE aggregate. The first stage is served by the index of
// the hint: the documents changed since the time. $unionWith adds one document, made over the whole collection by
// the sub-pipeline: the distinct string flag names, the documents that have a string flag, those of them without a
// Date updatedAt, and the clock of the server. The names are counted by two $group stages (one group for each name,
// then the groups are counted and their documents summed), not by one $addToSet: that accumulator holds every name
// in memory, does not spill, and fails with code 146 at about a million flags. The type of the field is tested with an
// expression, so an array that holds a string is no name (a plain $type match would take it). The sub-pipeline reads
// only flag and updatedAt: with a compound index on both, the server answers it from the index keys alone.
func deltaPipeline(collection string, since time.Time) mongo.Pipeline {
	isString := bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$type", Value: "$" + flagField}}, "string"}}}
	isDate := bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$type", Value: "$" + updatedField}}, "date"}}}

	counts := mongo.Pipeline{
		{{Key: stageProject, Value: bson.D{
			{Key: idField, Value: 0},
			{Key: flagField, Value: 1},
			{Key: markName, Value: isString},
			{Key: markStamped, Value: isDate},
		}}},
		{{Key: stageMatch, Value: bson.D{{Key: markName, Value: true}}}},
		{{Key: stageGroup, Value: bson.D{
			{Key: idField, Value: "$" + flagField},
			{Key: fieldDocs, Value: bson.D{{Key: operatorSum, Value: 1}}},
			{Key: fieldUnstamped, Value: bson.D{{Key: operatorSum, Value: bson.D{
				{Key: "$cond", Value: bson.A{"$" + markStamped, 0, 1}},
			}}}},
		}}},
		{{Key: stageGroup, Value: bson.D{
			{Key: idField, Value: nil},
			{Key: "names", Value: bson.D{{Key: operatorSum, Value: 1}}},
			{Key: fieldDocs, Value: bson.D{{Key: operatorSum, Value: "$" + fieldDocs}}},
			{Key: fieldUnstamped, Value: bson.D{{Key: operatorSum, Value: "$unstamped"}}},
		}}},
		{{Key: stageProject, Value: bson.D{
			{Key: idField, Value: 0},
			{Key: fieldDocs, Value: 1},
			{Key: fieldUnstamped, Value: 1},
			{Key: "names", Value: 1},
		}}},
		{{Key: "$addFields", Value: bson.D{{Key: "now", Value: "$$NOW"}, {Key: answerMarker, Value: true}}}},
	}

	changed := mongo.Pipeline{
		{{Key: stageMatch, Value: bson.D{{Key: updatedField, Value: bson.D{{Key: "$gte", Value: since}}}}}},
	}

	union := bson.D{
		{Key: "$unionWith", Value: bson.D{{Key: "coll", Value: collection}, {Key: "pipeline", Value: changed}}},
	}

	return slices.Concat(counts, mongo.Pipeline{union})
}

// indexRefused tells the error of a statement whose hint names no index: BadValue is the generic code of the server, so
// the message is read too.
func indexRefused(err error) bool {
	command, ok := errors.AsType[mongo.CommandError](err)

	return ok && command.Code == codeBadValue && strings.Contains(command.Message, msgNoIndex)
}

// statementFailed tells that the statement failed for a reason that the pass reads past: the plain find serves it.
func statementFailed(err error) bool { return err != nil }

// statementRefused tells the error of a statement that the server refuses (BadValue) for a reason other than the
// missing index: the server cannot give a delta, and the file is read in full.
func statementRefused(err error) bool {
	command, ok := errors.AsType[mongo.CommandError](err)

	return ok && command.Code == codeBadValue && !strings.Contains(command.Message, msgNoIndex)
}

// facetTooLarge tells the error of a statement whose answer or group is over a limit of the server.
func facetTooLarge(err error) bool {
	command, ok := errors.AsType[mongo.CommandError](err)
	if !ok {
		return false
	}

	switch command.Code {
	case codeBSONObjectTooLarge, codeFacetTooLarge, codeGroupMemory, codeMemoryLimit:
		return true
	}

	return false
}

// notReplicaSet tells the error of the read concern snapshot on a server that does not support it.
func notReplicaSet(err error) bool {
	command, ok := errors.AsType[mongo.CommandError](err)

	return ok && command.Code == codeNotReplicaSet
}

// aggregate runs the delta statement under the read concern snapshot, which a replica set honours: both parts then
// read one point in time. A server that refuses it (code 123) is asked again with the default concern, and the store
// remembers that for every later statement; the count and the delta are then two scans that heal within one pass.
func (s *Store) aggregate(ctx context.Context, collection string, since time.Time) (*mongo.Cursor, error) {
	opts := options.Aggregate().SetHint(updatedIndex).SetAllowDiskUse(true)

	s.mu.Lock()
	snapshot := !s.noSnapshot
	s.mu.Unlock()

	if snapshot {
		coll := s.database.Collection(collection, options.Collection().SetReadConcern(readconcern.Snapshot()))

		cursor, err := coll.Aggregate(ctx, deltaPipeline(collection, since), opts)
		if !notReplicaSet(err) {
			return cursor, aggregateFailed(err)
		}

		s.mu.Lock()
		s.noSnapshot = true
		s.mu.Unlock()
	}

	cursor, err := s.database.Collection(collection).Aggregate(ctx, deltaPipeline(collection, since), opts)

	return cursor, aggregateFailed(err)
}

// aggregateFailed names the statement in an error of it; no error stays none.
func aggregateFailed(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("aggregate: %w", err)
}

// snapshot reads the documents changed since the time, with the three counts and the clock of the server, in one
// command. strip is the read of the update time of an opted in collection.
func (s *Store) snapshot(ctx context.Context, collection string, limit int64, since time.Time) (*harvest, error) {
	cursor, err := s.aggregate(ctx, collection, since)
	if err != nil {
		return nil, err
	}

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer closeCancel()

		//nolint:errcheck // best-effort cursor/stream close on return
		_ = cursor.Close(closeCtx)
	}()

	got := newHarvest(true)

	for cursor.Next(ctx) {
		marked, _ := cursor.Current.Lookup(answerMarker).BooleanOK()
		if marked {
			got.fromCounts(cursor.Current)

			continue
		}

		err = got.add(cursor.Current, limit)
		if err != nil {
			return nil, err
		}
	}

	err = cursor.Err()
	if err != nil {
		return nil, fmt.Errorf("aggregate: %w", err)
	}

	return got, nil
}

// fromCounts reads the count document of the statement.
func (h *harvest) fromCounts(raw bson.Raw) {
	names, _ := raw.Lookup("names").AsInt64OK()
	docs, _ := raw.Lookup(fieldDocs).AsInt64OK()
	unstamped, _ := raw.Lookup(fieldUnstamped).AsInt64OK()
	now, hasNow := raw.Lookup("now").DateTimeOK()

	h.answered, h.hasNow, h.now = true, hasNow, now
	h.names, h.docs, h.unstamped = int(names), int(docs), int(unstamped)
	h.count, h.counted = int(names), true
}

// delta reads the documents changed since the time. It reports whether the pass is over: a committed delta. A delta
// that the set refuses (the count disagrees) or that the server cannot answer for its size is not over: the caller
// reads in full, with the answer when the server gave one (it holds the clock).
func (s *Store) delta(
	ctx context.Context, set *deltaset.Set, state *fileState, collection string, limit int64, since time.Time,
) (attempt, error) {
	got, err := s.snapshot(ctx, collection, limit, since)

	switch {
	case facetTooLarge(err):
		s.settleAnswered(ctx, state, collection)

		return attempt{}, nil
	case errors.Is(err, objectstore.ErrTooLarge):
		return attempt{}, err
	case indexRefused(err):
		s.settleIndexGone(ctx, state, collection)

		return attempt{}, nil
	case statementRefused(err):
		state.failures, state.failing = 0, false
		s.settleRefused(ctx, state, collection, true)

		return attempt{failed: true}, nil
	case err != nil && ctx.Err() != nil:
		return attempt{}, classify(ctx, err)
	case statementFailed(err):
		// the mode is kept: the plain find serves this pass; the next pass asks again, until the backoff
		s.settleFailed(ctx, state, collection, err)

		return attempt{failed: true}, nil
	}

	s.settleAnswered(ctx, state, collection)
	s.settleRefused(ctx, state, collection, false)

	if !got.answered {
		return attempt{answer: got}, nil // an empty collection: the full read tells
	}

	if got.unstamped > 0 || got.docs > got.names {
		// invariant: a pass that will read in full never commits a delta (so the full read alone reports the change)
		// a document without a Date updatedAt, or two of one name: the count says nothing about what a delta cannot see.
		// The delta is not committed: the full read of the same pass decides and says why, and compares with the content
		// the set held before this pass, so that what it changes is served.
		return attempt{answer: got}, nil
	}

	next := nextUnreadable(state, got, false)
	agree(set, got, next)

	res := set.Delta(got.readOf())
	if res.Outcome != deltaset.Committed {
		return attempt{res: res, answer: got}, nil
	}

	state.clock, state.hasClock = got.now, true
	state.unreadable = next

	return attempt{res: res, answer: got, done: true}, nil
}

// staleBefore is the update time before which a document that changed at an unchanged or an older stamp shows an
// updatedAt that is not kept current: the clock of the server at the previous read less the overlap. A document
// stamped inside that window is read again by the deltas anyway. Zero (no previous read) matches no document.
func (s *Store) staleBefore(state *fileState) int64 {
	if !state.hasClock {
		return 0
	}

	return state.clock - s.overlap
}

// agree makes the count of the statement the count of the set: a name whose document cannot be read is counted by the
// server, and the set holds it only when it held it before (a read never applies an unreadable item).
func agree(set *deltaset.Set, got *harvest, unreadable map[string]int64) {
	for name := range unreadable {
		_, held := set.Held(name)
		if !held {
			got.count--
		}
	}
}

// nextUnreadable is the flag names of a file whose document cannot be read, with the update time they were found at,
// after the read: a delta lists only the documents it read, so it adds the names it found unreadable and drops the
// names it read well; a full read replaces the list.
func nextUnreadable(state *fileState, got *harvest, full bool) map[string]int64 {
	held := map[string]int64{}
	if !full {
		maps.Copy(held, state.unreadable)
	}

	for _, item := range got.items {
		if item.Unreadable {
			held[item.Key] = item.Updated
		} else {
			delete(held, item.Key)
		}
	}

	return held
}

// stampsStale tells whether a document of a full read has another definition than the held one while its update time
// is older than the bound: a write that did not move the update time, or moved it to an old value, of a document the
// previous read must already have held. A legitimate write is stamped by the clock of the server, after the bound.
func stampsStale(set *deltaset.Set, got *harvest, bound int64) bool {
	live := set.Live()
	if len(live) == 0 {
		return false
	}

	held := make(map[string]deltaset.Item, len(live))
	for _, item := range live {
		held[item.Key] = item
	}

	for _, item := range got.items {
		before, ok := held[item.Key]
		if ok && !item.Unreadable && item.Updated != 0 && item.Updated < bound &&
			!bytes.Equal(before.Definition, item.Definition) {
			return true
		}
	}

	return false
}

// settleStale moves the file in and out of the state of a collection whose update times are not kept current. It
// enters it at a full read that shows a document changed at an old update time. It leaves it after a backstop interval
// in which no full read showed one.
func (s *Store) settleStale(ctx context.Context, set *deltaset.Set, state *fileState, file string, stale bool) {
	now := s.elapsed()

	defer state.publish()

	switch {
	case stale:
		had := state.suspected
		state.suspected, state.suspectSince = true, now

		if !had {
			set.MarkDeltaUnavailable()
			s.logStale(ctx, file)
		}
	case state.suspected && now-state.suspectSince >= s.backstop:
		state.suspected = false

		s.logStaleGone(ctx, file)
	}
}
