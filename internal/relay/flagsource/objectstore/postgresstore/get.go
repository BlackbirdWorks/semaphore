package postgresstore

import (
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

	for file := range s.cache {
		if !slices.Contains(files, file) {
			delete(s.cache, file)
		}
	}

	for file := range s.unreadable {
		if !slices.Contains(files, file) {
			delete(s.unreadable, file)
		}
	}
}

// Get implements [objectstore.ObjectStore]. The answer is the flag file of the table.
//
//   - The ETag is the SHA-256 of that document, so an unchanged table is [objectstore.ErrNotModified]. The document is
//     rebuilt with its names in order and its definitions in canonical form: rows that differ only in the order they
//     are read in, or in the order of the members of their JSON, give the same ETag.
//   - Modified is the largest update time of the rows when the table has [UpdatedColumn], and the zero time when it has
//     none: PostgreSQL keeps no modification time for a table, and the time of a replica would differ between readers.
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
			return objectstore.Object{}, fmt.Errorf("%w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("%w", err)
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

	s.logTransitions(ctx, key, file, res, ready)

	return s.answer(file, set, res, req, limit)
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

	plan := set.Plan()

	if !plan.Full {
		got, err := s.snapshot(ctx, key, limit, true, time.UnixMilli(plan.Since).UTC())

		switch {
		case columnMissing(err):
			return s.lostColumn(ctx, set, key, file, limit, err)
		case err != nil:
			return deltaset.Result{}, false, err
		}

		res := set.Delta(got.readOf())
		if res.Outcome == deltaset.Committed {
			s.reportUnreadable(ctx, file, got, false)

			return res, true, nil
		}
	}

	got, err := s.snapshot(ctx, key, limit, false, time.Time{})

	switch {
	case columnMissing(err):
		return s.lostColumn(ctx, set, key, file, limit, err)
	case err != nil:
		return deltaset.Result{}, false, err
	}

	res := set.Full(got.readOf())
	s.reportLeftOut(ctx, file, got)
	s.reportUnreadable(ctx, file, got, true)

	return res, true, nil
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

	s.remember(ctx, key, found)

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
	s.reportLeftOut(ctx, file, got)
	s.reportUnreadable(ctx, file, got, true)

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

	return objectstore.Object{Bytes: body, ETag: etag, Modified: set.Modified()}, nil
}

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

			return nil, "", fmt.Errorf("postgresql flag file: %w", err)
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
