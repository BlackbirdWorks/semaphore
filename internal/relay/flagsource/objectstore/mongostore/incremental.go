package mongostore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// defaultBackstop is the interval of the full read when the setting gives none. It bounds what a delta cannot see: a
// write that kept its update time, a write whose update time lies before the mark, a restore that brings back older
// update times, and a document that a writer stamped with a clock that is far behind.
const defaultBackstop = 10 * time.Minute

// The error codes of a $facet whose answer is over the limit of one document (16 MiB): BSONObjectTooLarge, and the
// code the stage itself raises since MongoDB 5.0.
const (
	codeBSONObjectTooLarge = 10334
	codeFacetTooLarge      = 4031700
)

// readMode is what the last full read of a collection showed about its update times.
type readMode int

const (
	// modeUnknown: no full read yet, or the collection holds no flag.
	modeUnknown readMode = iota
	// modeLegacy: no document has a Date updatedAt; every pass reads the whole collection, as before the field.
	modeLegacy
	// modePartial: some documents have a Date updatedAt and some have not; every pass reads the whole collection.
	modePartial
	// modeReady: every document has a Date updatedAt; a pass reads only the documents changed since the sync mark.
	modeReady
)

// modeOf is the mode a full read shows.
func modeOf(got *harvest) readMode {
	switch {
	case got.stamped+got.unstamped == 0:
		return modeUnknown
	case got.stamped == 0:
		return modeLegacy
	case got.unstamped > 0:
		return modePartial
	default:
		return modeReady
	}
}

// facetPipeline is the statement of an incremental read: ONE aggregate, so the number of flag names of the collection,
// the documents changed since the mark and the clock of the server are one snapshot and agree. $facet runs its
// branches over the same input; the clock is added to its one output document, which exists even when the collection
// is empty. The count is of the distinct string names (a document without one is no flag; two documents of one name
// are one flag, as in the file). A document without a Date updatedAt is in no delta: $gte compares Dates only.
func facetPipeline(since time.Time) mongo.Pipeline {
	return mongo.Pipeline{
		{{Key: "$facet", Value: bson.D{
			{Key: "count", Value: bson.A{
				bson.D{{Key: "$match", Value: bson.D{{Key: flagField, Value: bson.D{{Key: "$type", Value: "string"}}}}}},
				bson.D{{Key: "$group", Value: bson.D{{Key: idField, Value: "$" + flagField}}}},
				bson.D{{Key: "$count", Value: "n"}},
			}},
			{Key: "changed", Value: bson.A{
				bson.D{{Key: "$match", Value: bson.D{{Key: updatedField, Value: bson.D{{Key: "$gte", Value: since}}}}}},
			}},
		}}},
		{{Key: "$addFields", Value: bson.D{{Key: "now", Value: "$$NOW"}}}},
	}
}

// clockPipeline asks one document for the clock of the server.
func clockPipeline() mongo.Pipeline {
	return mongo.Pipeline{
		{{Key: "$limit", Value: 1}},
		{{Key: "$project", Value: bson.D{{Key: idField, Value: 0}, {Key: "now", Value: "$$NOW"}}}},
	}
}

// facetTooLarge tells the error of a delta whose answer is over the limit of a document.
func facetTooLarge(err error) bool {
	var command mongo.CommandError
	if !errors.As(err, &command) {
		return false
	}

	return command.Code == codeBSONObjectTooLarge || command.Code == codeFacetTooLarge
}

// snapshot reads the documents changed since the time, with the count and the clock of the server, in one command.
func (s *Store) snapshot(ctx context.Context, collection string, limit int64, since time.Time) (*harvest, error) {
	cursor, err := s.database.Collection(collection).Aggregate(ctx, facetPipeline(since))
	if err != nil {
		return nil, fmt.Errorf("aggregate: %w", err)
	}

	defer func() { _ = cursor.Close(ctx) }()

	if !cursor.Next(ctx) {
		err = cursor.Err()
		if err == nil {
			err = errNoFacet
		}

		return nil, err
	}

	got := newHarvest()

	err = got.fromFacet(cursor.Current, limit)
	if err != nil {
		return nil, err
	}

	return got, nil
}

// errNoFacet is the cause of an aggregate that answered no document, which $facet never does.
var errNoFacet = errors.New("mongostore: the delta statement gave no answer")

// fromFacet reads the one document of the delta statement.
func (h *harvest) fromFacet(raw bson.Raw, limit int64) error {
	count, err := raw.LookupErr("count")
	if err != nil {
		return fmt.Errorf("facet count: %w", err)
	}

	counts, _ := count.Array().Values()
	if len(counts) > 0 {
		first, isDoc := counts[0].DocumentOK()
		if isDoc {
			n, _ := first.Lookup("n").AsInt64OK()
			h.count = int(n)
		}
	}

	now, isDate := raw.Lookup("now").DateTimeOK()
	if !isDate {
		return fmt.Errorf("facet clock: %w", errNoFacet)
	}

	h.now, h.counted, h.hasNow = now, true, true

	changed, err := raw.LookupErr("changed")
	if err != nil {
		return fmt.Errorf("facet changed: %w", err)
	}

	docs, err := changed.Array().Values()
	if err != nil {
		return fmt.Errorf("facet changed: %w", err)
	}

	for _, value := range docs {
		doc, isDocument := value.DocumentOK()
		if !isDocument {
			continue
		}

		err = h.add(doc, limit)
		if err != nil {
			return err
		}
	}

	return nil
}

// serverNow asks the server for its clock, through a document of the collection. It reports false when the collection
// has no document or the command fails: a full read then supplies no store time, which the set tolerates.
func (s *Store) serverNow(ctx context.Context, collection string) (int64, bool) {
	cursor, err := s.database.Collection(collection).Aggregate(ctx, clockPipeline())
	if err != nil {
		return 0, false
	}

	defer func() { _ = cursor.Close(ctx) }()

	if !cursor.Next(ctx) {
		return 0, false
	}

	return cursor.Current.Lookup("now").DateTimeOK()
}

// delta reads the documents changed since the time. It reports whether the pass is over: a committed delta. A delta
// that the set refuses (the count disagrees) or that the server cannot answer for its size is not over: the caller
// reads in full.
func (s *Store) delta(
	ctx context.Context, set *deltaset.Set, collection, file string, limit int64, since time.Time,
) (deltaset.Result, bool, error) {
	got, err := s.snapshot(ctx, collection, limit, since)

	switch {
	case facetTooLarge(err):
		return deltaset.Result{}, false, nil
	case errors.Is(err, objectstore.ErrTooLarge):
		return deltaset.Result{}, false, fmt.Errorf("%w", err)
	case err != nil:
		return deltaset.Result{}, false, classify(ctx, err)
	}

	next := s.nextUnreadable(file, got, false)
	agree(set, got, next)

	res := set.Delta(got.readOf())
	if res.Outcome != deltaset.Committed {
		return res, false, nil
	}

	s.keepClock(file, got.now)
	s.keepUnreadable(file, next)

	return res, true, nil
}

// keepClock keeps the clock of the server at a committed read of the file.
func (s *Store) keepClock(file string, now int64) {
	s.mu.Lock()
	s.clocks[file] = now
	s.mu.Unlock()
}

// staleBefore is the update time before which a document that changed at an unchanged stamp shows an updatedAt that is
// not kept current: the clock of the server at the previous read less the overlap. A document stamped inside that
// window is read again by the deltas anyway, and two writes in one millisecond are legitimate. Zero (no previous
// read) matches no document.
func (s *Store) staleBefore(file string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	last, ok := s.clocks[file]
	if !ok {
		return 0
	}

	return last - s.overlap
}

// agree makes the count of the statement the count of the set: a name whose document cannot be read is counted by the
// server, and the set holds it only when it held it before (a read never applies an unreadable item).
func agree(set *deltaset.Set, got *harvest, unreadable map[string]int64) {
	if !got.counted {
		return
	}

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
func (s *Store) nextUnreadable(file string, got *harvest, full bool) map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	held := map[string]int64{}
	if !full {
		maps.Copy(held, s.unreadable[file])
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

// keepUnreadable remembers the unreadable names of a committed read.
func (s *Store) keepUnreadable(file string, next map[string]int64) {
	s.mu.Lock()
	s.unreadable[file] = next
	s.mu.Unlock()
}

// stampsStale tells whether a document of a full read has the update time of the held one and another definition, and
// that update time is older than the bound: a write that did not move the update time of a document the previous read
// must already have held.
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
		if ok && !item.Unreadable && item.Updated != 0 && item.Updated < bound && before.Updated == item.Updated &&
			!bytes.Equal(before.Definition, item.Definition) {
			return true
		}
	}

	return false
}

// suspected tells that the file is read in full at every pass because its update times were found not to be kept
// current.
func (s *Store) suspected(file string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.suspect[file]

	return ok
}

// settleStale moves the file in and out of the state of a collection whose update times are not kept current. It
// enters it at a full read that shows a document changed at one update time. It leaves it after a backstop interval in
// which no full read showed one.
func (s *Store) settleStale(ctx context.Context, set *deltaset.Set, file string, stale bool) {
	s.mu.Lock()
	since, had := s.suspect[file]
	now := s.elapsed()

	switch {
	case stale:
		s.suspect[file] = now
	case had && now-since >= s.backstop:
		delete(s.suspect, file)
	default:
		s.mu.Unlock()

		return
	}

	s.mu.Unlock()

	switch {
	case stale && !had:
		set.MarkDeltaUnavailable()
		s.logStale(ctx, file)
	case !stale:
		s.logStaleGone(ctx, file)
	}
}
