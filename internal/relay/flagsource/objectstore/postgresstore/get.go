package postgresstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// Stats is the state of the files the store holds, sorted by file: passes, items applied, the high water mark, whether
// the clock of the server was supplied, and whether the table lacks what a delta needs (deltaUnavailable).
func (s *Store) Stats() []deltaset.KeyStats { return s.group.Stats() }

// Retain keeps the state of the files of the keys and drops the state of every other file: its set and the file it
// built, so that a file that leaves the configuration is not held (or shown by Stats) for good, and one that comes
// back starts with a full read. A key that is no key of a file is ignored. A read of a dropped file that is in flight
// finishes on the state it holds, which nothing refers to afterwards.
func (s *Store) Retain(keys []string) {
	files := make([]string, 0, len(keys))

	for _, key := range keys {
		_, ok := storekit.ParsePostgresKey(key)
		if ok {
			files = append(files, strings.TrimSuffix(key, KeySuffix))
		}
	}

	s.group.Retain(files)

	s.mu.Lock()
	defer s.mu.Unlock()

	keepOnly(s.cache, files)
	keepOnly(s.unreadable, files)
	keepOnly(s.suspect, files)
	keepOnly(s.wasReady, files)
	keepOnly(s.duplicates, files)
	keepOnly(s.clocks, files)
}

// keepOnly drops the entries of the files that are not in the list.
func keepOnly[V any](held map[string]V, files []string) {
	for file := range held {
		if !slices.Contains(files, file) {
			delete(held, file)
		}
	}
}

// Get implements [objectstore.ObjectStore]. The answer is the flag file of the table.
//
//   - The ETag is the SHA-256 of that document, so an unchanged table is [objectstore.ErrNotModified]. The document is
//     rebuilt with its names in order and its definitions in canonical form: rows that differ only in the order they
//     are read in, or in the order of the members of their JSON, give the same ETag.
//   - Modified is the largest update time of the rows of the flags served now when the table is read with
//     [UpdatedColumn] (a row whose update time is past the server clock plus the overlap does not count), and the zero
//     time otherwise, a table with the column but no trigger included: PostgreSQL keeps no modification time for a
//     table. A reader that starts now and one that has read before report the same time for the same flags; a hard
//     delete of the newest row lowers it, and the ETag, not this time, tells a change.
//   - A table that does not exist is [objectstore.ErrNotFound]; one that exists and holds no row is the empty flag set.
//   - A table with the column [UpdatedColumn] (a timestamptz) and an enabled BEFORE INSERT OR UPDATE row trigger that
//     sets it is read in full on the first pass, at every backstop interval and after a count that disagrees; the
//     other passes read the rows changed since the sync mark less the overlap, with the number of rows of the file and
//     the clock of the server, in ONE statement (one snapshot). A table without them is read in full at every pass, as
//     before, with one INFO line per change that says what is missing.
//   - A row whose config is no JSON object keeps the definition held for its flag name (it is absent when none is
//     held); a row without a flag name is left out.
//   - A failed read leaves the state of the file as it was, and a read whose context ends is a failed read, never a
//     file with no flags.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	key, ok := storekit.ParsePostgresKey(req.Key)
	if !ok {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // a table keeps no versions
	}

	ctx, cancel := context.WithTimeout(logctx.With(ctx, s.logger), s.timeout)
	defer cancel()

	file := strings.TrimSuffix(req.Key, KeySuffix)

	var obj objectstore.Object

	err := s.group.Pass(ctx, file, func(set *deltaset.Set) error {
		var passErr error

		obj, passErr = s.pass(ctx, set, key, file, req)

		return passErr
	})
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return objectstore.Object{}, fmt.Errorf("read row: %w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("read row: %w", err)
	}

	return obj, nil
}

// pass is one pass of one file: the read the plan asks for, then the answer.
func (s *Store) pass(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, req objectstore.GetRequest,
) (objectstore.Object, error) {
	limit := max(req.Limit, 0)

	found, err := s.capabilityOf(ctx, key)
	if err != nil {
		return objectstore.Object{}, err
	}

	res, ready, err := s.read(ctx, set, key, file, found, limit)
	if err != nil {
		return objectstore.Object{}, err
	}

	s.logPass(ctx, set, key, file, res, ready)

	return s.answer(file, set, res, req, limit)
}

// logPass logs the changes of state of a pass that read with the update column. A pass that follows one that did not
// is the opt-in: rows that had no update time then have one now, which is no news, and rows that still have none are.
func (s *Store) logPass(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, res deltaset.Result, ready bool,
) {
	s.mu.Lock()
	before := s.wasReady[file]
	s.wasReady[file] = ready
	s.mu.Unlock()

	if !ready {
		return
	}

	if !before {
		res.Transitions.WithoutUpdateCleared = false
		res.Transitions.WithoutUpdateAppeared = set.Stats().ItemsWithoutUpdate > 0
	}

	logChanges(ctx, key, file, res)
}

// read does the read the plan says and commits it. A delta that the set refuses (the count disagrees) is followed by
// the full read in the same pass. A table that cannot give a delta is read in full by the plain statement. It reports
// whether the pass read with the update column.
func (s *Store) read(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, found capability, limit int64,
) (deltaset.Result, bool, error) {
	if found != capReady {
		res, err := s.readPlain(ctx, set, key, file, found, limit)

		return res, false, err
	}

	if !s.suspected(file) && !s.duplicated(file) {
		plan := set.Plan()
		if !plan.Full {
			done, err := s.delta(ctx, set, key, file, limit, time.UnixMilli(plan.Since).UTC())
			if done.over || err != nil {
				return done.res, done.ready, err
			}
		}
	}

	return s.full(ctx, set, key, file, limit)
}

// deltaPass is the answer of a delta read: the result, whether the pass read with the update column, and whether the
// pass is over (a committed delta, or the pass of a table that lost its update column). A delta that the set refuses is
// not over: the caller reads in full.
type deltaPass struct {
	res   deltaset.Result
	ready bool
	over  bool
}

// delta reads the rows changed since the time.
func (s *Store) delta(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, limit int64, since time.Time,
) (deltaPass, error) {
	got, err := s.snapshot(ctx, key, limit, true, since)

	switch {
	case columnMissing(err):
		res, ready, lostErr := s.lostColumn(ctx, set, key, file, limit, err)

		return deltaPass{res: res, ready: ready, over: true}, lostErr
	case err != nil:
		return deltaPass{over: true}, err
	}

	if got.standby {
		// a standby lags behind the primary: its update times cannot mark a sync; the pass reads in full
		s.remember(ctx, key, capStandby, s.elapsed())

		return deltaPass{ready: true}, nil
	}

	if got.duplicated() || got.unstamped() {
		// the rows of the delta cannot tell the winner of a flag name from the rows outside the window, and a row without
		// a usable update time cannot be told from the held one: the whole file settles it
		return deltaPass{ready: true}, nil
	}

	next := s.nextUnreadable(file, got, false)
	agree(set, got, next)

	res := set.Delta(got.readOf())
	if res.Outcome != deltaset.Committed {
		return deltaPass{res: res, ready: true}, nil
	}

	s.keepClock(file, got.now)

	s.reportUnreadable(ctx, key, file, next)

	return deltaPass{res: res, ready: true, over: true}, nil
}

// full reads the whole file with the update times and commits it. It looks at the rows against the held ones: a row
// whose definition changed while its update time did not shows that the writers do not keep the column current.
func (s *Store) full(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, limit int64,
) (deltaset.Result, bool, error) {
	got, err := s.snapshot(ctx, key, limit, false, time.Time{})

	switch {
	case columnMissing(err):
		return s.lostColumn(ctx, set, key, file, limit, err)
	case err != nil:
		return deltaset.Result{}, false, err
	}

	if got.standby {
		s.remember(ctx, key, capStandby, s.elapsed())
	}

	// rows of one flag name that change winner are no sign of a column that is not kept current
	stale := !got.duplicated() && !s.duplicated(file) && stampsStale(set, got, s.staleBefore(file))
	next := s.nextUnreadable(file, got, true)
	agree(set, got, next)

	if s.settleDuplicates(ctx, key, file, got.duplicated()) {
		set.MarkDeltaUnavailable() // the stats say that every pass is a full read
	}

	res := set.Full(got.readOf())
	s.reportLeftOut(ctx, key, file, got)
	s.reportUnreadable(ctx, key, file, next)
	s.settleStale(ctx, set, key, file, stale)
	s.keepClock(file, got.now)

	return res, true, nil
}

// keepClock keeps the clock of the server at a committed read of the file.
func (s *Store) keepClock(file string, now int64) {
	s.mu.Lock()
	s.clocks[file] = now
	s.mu.Unlock()
}

// staleBefore is the update time before which a row that changed at an unchanged stamp shows a column that is not kept
// current: the clock of the server at the previous read less the overlap. A row stamped inside that window is read
// again by the deltas anyway, and two writes in one millisecond are legitimate. Zero (no previous read) matches no row.
func (s *Store) staleBefore(file string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	last, ok := s.clocks[file]
	if !ok {
		return 0
	}

	return last - s.overlap
}

// agree makes the count of the statement the count of the set: a name whose config cannot be read is counted by the
// statement, and the set holds it only when it held it before (a read never applies an unreadable item).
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

// stampsStale tells whether a row of a full read has the update time of the held row and another definition, and that
// update time is older than the bound: a write that did not move the update time of a row the previous read must
// already have held.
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

// duplicated tells that a flag name has several rows in the file, so that the file is read in full at every pass.
func (s *Store) duplicated(file string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.duplicates[file]
}

// settleDuplicates keeps whether a flag name has several rows in the file, logs a change of it once, and tells whether
// they exist now.
func (s *Store) settleDuplicates(ctx context.Context, key storekit.PostgresKey, file string, now bool) bool {
	s.mu.Lock()
	before := s.duplicates[file]

	if now {
		s.duplicates[file] = true
	} else {
		delete(s.duplicates, file)
	}

	s.mu.Unlock()

	if now != before {
		logDuplicates(ctx, key, file, now)
	}

	return now
}

// suspected tells that the file is read in full at every pass because its update times were found not to be kept
// current.
func (s *Store) suspected(file string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.suspect[file]

	return ok
}

// settleStale moves the file in and out of the state of a table whose update times are not kept current. It enters it
// at a full read that shows a row changed at one update time. It leaves it after a backstop interval in which no full
// read showed one, and the catalog was asked again.
func (s *Store) settleStale(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, stale bool,
) {
	s.mu.Lock()
	since, had := s.suspect[file]
	now := s.elapsed()

	switch {
	case stale:
		s.suspect[file] = now
	case had && now-since >= s.backstop && s.caps[capabilityKey(key)].at > since:
		delete(s.suspect, file)
	default:
		s.mu.Unlock()

		return
	}

	s.mu.Unlock()

	switch {
	case stale && !had:
		set.MarkDeltaUnavailable()
		logStale(ctx, key, file)
	case !stale:
		logStaleGone(ctx, key, file)
	}
}

// lostColumn follows a statement that failed for an undefined column. It asks the catalog: when the update column (or
// its trigger) is gone the table is read in the plain way from now on; when it is not, a column of the setting is
// wrong, and that failure is the answer (and is logged).
func (s *Store) lostColumn(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, limit int64, failed error,
) (deltaset.Result, bool, error) {
	found, err := s.probe(ctx, key)
	if err != nil {
		return deltaset.Result{}, false, err
	}

	if found == capReady || found == capNoTable {
		s.logColumn(ctx, key)

		return deltaset.Result{}, false, failed
	}

	s.remember(ctx, key, found, s.elapsed())

	res, err := s.readPlain(ctx, set, key, file, found, limit)

	return res, false, err
}

// readPlain reads the whole table with the plain statement, which needs no update column, and commits it as a full
// read. The set is marked, so that the stats say that every pass is a full read and why.
func (s *Store) readPlain(
	ctx context.Context, set *deltaset.Set, key storekit.PostgresKey, file string, found capability, limit int64,
) (deltaset.Result, error) {
	var marked deltaset.Result

	if found != capNoTable {
		marked = set.MarkDeltaUnavailable()
	}

	got, err := s.plain(ctx, key, limit)
	if err != nil {
		return deltaset.Result{}, err
	}

	res := set.Full(got.readOf())
	res.Transitions.DeltaUnavailableEntered = marked.Transitions.DeltaUnavailableEntered

	s.reportLeftOut(ctx, key, file, got)
	s.reportUnreadable(ctx, key, file, s.nextUnreadable(file, got, true))

	return res, nil
}

// plain is the plain statement: every row of the table (or of the flag set) with the name and the config.
func (s *Store) plain(ctx context.Context, key storekit.PostgresKey, limit int64) (*harvest, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sql, args := s.query(key, limit)

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, s.failure(ctx, key, err)
	}

	defer rows.Close()

	got := newHarvest()

	for rows.Next() {
		var (
			one  row
			over *bool
		)

		// a NULL name is a row that is no flag; a column of a type that cannot be read as text fails the read
		err = rows.Scan(&one.name, &one.config, &over)
		if err != nil {
			return nil, s.failure(ctx, key, err)
		}

		one.over = over != nil && *over

		err = got.add(one, limit)
		if err != nil {
			cancel() // before the deferred close, which would read the rest of the answer

			return nil, err
		}
	}

	err = rows.Err()
	if err != nil {
		return nil, s.failure(ctx, key, err)
	}

	return got, nil
}

// answer builds the object of a committed pass. The file is built again only when the live content changed (or when no
// file is held: the first pass, or after a file that was refused for its size).
func (s *Store) answer(
	file string, set *deltaset.Set, res deltaset.Result, req objectstore.GetRequest, limit int64,
) (objectstore.Object, error) {
	body, etag, err := s.file(file, set, res.Changed)
	if err != nil {
		return objectstore.Object{}, err
	}

	switch {
	case req.ETag == etag:
		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(body)) > limit:
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	modified := s.modified(file, set)

	return objectstore.Object{Bytes: body, ETag: etag, Modified: modified}, nil
}

// modified is the modification time of the flag file: the largest update time of the rows of the flags it holds now
// (zero when none has one), so that a reader that starts now and one that has read before report the same time for the
// same flags. An update time past the clock of the server at the last read plus the overlap is a writer error and does
// not count. A hard delete of the newest row can lower it: the ETag, not this time, tells a change.
func (s *Store) modified(file string, set *deltaset.Set) time.Time {
	s.mu.Lock()
	clock, known := s.clocks[file]
	overlap := s.overlap
	s.mu.Unlock()

	top := set.MaxUpdated(clock+overlap, known)
	if top <= 0 {
		return time.Time{}
	}

	return time.UnixMilli(top).UTC()
}

func (s *Store) file(file string, set *deltaset.Set, changed bool) ([]byte, string, error) {
	s.mu.Lock()
	held, ok := s.cache[file]
	s.mu.Unlock()

	if ok && !changed && held.owner == set {
		return held.body, held.etag, nil
	}

	flags := storekit.NewFlagFile(math.MaxInt64)

	for _, item := range set.Live() {
		err := flags.Put(item.Key, item.Definition)
		if err != nil {
			s.mu.Lock()
			if s.group.Current(file) == set {
				delete(s.cache, file)
			}
			s.mu.Unlock()

			return nil, "", fmt.Errorf("postgresql flag file: %w", err)
		}
	}

	body, err := flags.Marshal()
	if err != nil {
		s.mu.Lock()
		if s.group.Current(file) == set {
			delete(s.cache, file)
		}
		s.mu.Unlock()

		return nil, "", &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	sum := sha256.Sum256(body)
	held = assembled{owner: set, body: body, etag: hex.EncodeToString(sum[:])}

	s.mu.Lock()
	if s.group.Current(file) == set {
		s.cache[file] = held
	}
	s.mu.Unlock()

	return held.body, held.etag, nil
}
