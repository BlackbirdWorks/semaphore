package segment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// ImportCmd makes the members of a segment the ids of the input.
type ImportCmd struct {
	Common `embed:""`

	SourceConnection string        `help:"${helpSegSrc}"   name:"source-connection"`
	From             string        `help:"${helpSegFrom}"  name:"from"              required:"true"`
	Format           string        `default:"lines"        enum:"lines,csv"         help:"${helpSegFormat}" name:"format"`
	MaxObjects       int           `default:"1000"         help:"${helpSegMaxObj}"  name:"max-objects"`
	Column           int           `default:"1"            help:"${helpSegColumn}"  name:"column"`
	BatchSize        int           `default:"1000"         help:"${helpSegBatch}"   name:"batch-size"`
	MaxLineBytes     int           `default:"65536"        help:"${helpSegMaxLine}" name:"max-line-bytes"`
	TempTTL          time.Duration `default:"1h"           help:"${helpSegTTL}"     name:"temp-ttl"`
	LockTTL          time.Duration `default:"1m"           help:"${helpSegLockTTL}" name:"lock-ttl"`
	AllowEmpty       bool          `help:"${helpSegEmpty}" name:"allow-empty"`
	DryRun           bool          `help:"${helpSegDry}"   name:"dry-run"`
	Diff             bool          `help:"${helpSegDiff}"  name:"diff"`
}

// recordPoint is the state of the metadata that a fingerprint is recorded for: the identity of the record and its
// version.
type recordPoint struct {
	epoch   string
	version int64
}

// diffOptions are the settings of a diff import.
type diffOptions struct {
	Segment    string
	Batch      int
	AllowEmpty bool
	DryRun     bool
}

// Run imports the ids. A file or standard input is opened before the store is, so that a bad input fails first; an
// s3 source needs the bootstrap file, which the session has read.
func (cmd *ImportCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	opts := segmentadmin.ReaderOptions{
		Format: segmentadmin.Format(cmd.Format), Column: cmd.Column, MaxLineBytes: cmd.MaxLineBytes,
	}

	if isObjectURL(cmd.From) {
		sess, err := open(ctx, &cmd.Common, parent.Debug, streams, deps)
		if err != nil {
			return wrapErr(err)
		}
		defer sess.close()

		sess.lockTTL = cmd.LockTTL

		stream, err := cmd.openObjects(ctx, sess, deps, opts)
		if err != nil {
			return wrapErr(err)
		}
		defer func() {
			closeErr := stream.Close()
			if closeErr != nil {
				logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "closing the segment object stream failed",
					slogkit.Err(closeErr))
			}
		}()

		return cmd.load(ctx, sess, stream, stream.Fingerprint())
	}

	src, closeSrc, err := input(ctx, cmd.From, nil, deps, opts)
	if err != nil {
		return wrapErr(err)
	}
	defer closeSrc()

	sess, err := open(ctx, &cmd.Common, parent.Debug, streams, deps)
	if err != nil {
		return wrapErr(err)
	}
	defer sess.close()

	sess.lockTTL = cmd.LockTTL

	return cmd.load(ctx, sess, src, "")
}

// load imports src. The keys layout has no swap, so it is always the diff; so is a store with no admin port (the
// writer replaces a set in one write there).
func (cmd *ImportCmd) load(ctx context.Context, sess *session, src segmentadmin.Source, fingerprint string) error {
	if cmd.Diff || sess.target.Layout == redissegment.LayoutKeys || sess.plain != nil {
		return cmd.diffIn(ctx, sess, src, fingerprint)
	}

	return cmd.swapIn(ctx, sess, src, fingerprint)
}

// swapIn imports src. The fingerprint of a source that has one is recorded with the swap.
func (cmd *ImportCmd) swapIn(ctx context.Context, sess *session, src segmentadmin.Source, fingerprint string) error {
	rep, err := sess.swap(ctx, src, &segmentadmin.ImportOptions{
		BatchSize: cmd.BatchSize, TempTTL: cmd.TempTTL, LockTTL: cmd.LockTTL, AllowEmpty: cmd.AllowEmpty,
		DryRun: cmd.DryRun, Fingerprint: fingerprint,
	})
	if rep != nil {
		reportErr := sess.report(ctx, cmd.Segment, rep)
		if err == nil {
			err = reportErr
		}
	}

	return wrapErr(err)
}

// swap imports src by the atomic swap, with a mark before it and a record after it. The import holds the lock of the
// segment (the lock of the writer is the same key, so no other writer works meanwhile) when the mark is set: the order
// is lock, mark, swap, release, record. A mark that is set before the lock could be ended by a bump of another process
// that comes in before the lock is taken, and the swap would then run with no mark of its own. The mark is set through
// the writer's own call under the token of the import lock (the store checks it in the step of the write; the call
// takes no lock of its own, so the two locks are never held in opposite orders): the import lock is released before
// the record takes the writer lock. A process that dies anywhere after the mark leaves a mark that a repeat of the
// command, or a bump, repairs; the record (the version counts up, the members are the true count) clears that mark
// through the code that the writer's own calls use, so that stat and a later diff import never see a record that the
// swap made false. The swap has written the version key; the record does not write it again. A dry run
// sets no mark. A swap that provably changed nothing (refused, or failed before the swap) takes its mark away again,
// and says so when that fails; one whose result is unknown leaves it, and the next call announces.
//
// The fingerprint of the source is the last write of the round: the swap runs without it (and so removes the old one,
// which no longer describes the set), and it is recorded once the metadata is. A failure on the way leaves no
// fingerprint, so a repeat of the same sync round does the work again instead of skipping it.
func (s *session) swap(
	ctx context.Context, src segmentadmin.Source, opts *segmentadmin.ImportOptions,
) (*segmentadmin.Report, error) {
	swapOpts := *opts
	swapOpts.Fingerprint = ""

	var (
		writer  *segments.Writer
		mark    segmentpending.Mark
		marked  bool
		markErr error
	)

	if !opts.DryRun {
		var err error

		writer, err = s.writer(0)
		if err != nil {
			return nil, err
		}

		swapOpts.AfterLock = func(ctx context.Context, token string) error {
			var setErr error

			mark, setErr = segmentpending.MarkPending(ctx, writer, s.target.Name, token)
			if setErr != nil {
				markErr = setErr

				return fmt.Errorf("mark pending: %w", setErr)
			}

			marked = true

			return nil
		}
	}

	rep, err := segmentadmin.Import(ctx, s.store, s.target, src, &swapOpts)

	if markErr != nil {
		// the members are not touched: nothing was written
		if errors.Is(markErr, segments.ErrMetaKeyType) {
			return rep, s.hint(ctx, markErr) // a repeat cannot cure it: the hint says to remove the key by hand
		}

		return rep, &hinted{err: markErr, lines: []string{nextAgain}}
	}

	if rep == nil || !rep.Swapped {
		if marked && !errors.Is(err, segmentadmin.ErrSwapUnknown) {
			err = s.unmark(ctx, writer, mark, err) // the swap changed nothing: the mark would be false for ever
		}

		if err != nil {
			return rep, err
		}

		return rep, nil
	}

	if err != nil {
		return rep, err // swapped, not finished: the mark stays for the next call
	}

	recorded, adopted, err := segmentpending.RecordAdopted(
		ctx,
		writer,
		s.target.Name,
		mark,
		segmentpending.WithKeyWritten(),
	)
	if err != nil {
		return rep, s.recordFailure(ctx, err)
	}

	// version zero: the mark was ended by another writer, who has recorded since, so the set is not this run's alone
	return rep, s.recordFingerprint(
		ctx, opts.Fingerprint, stampOf(recorded, recorded.MetaWritten), exclusive(recorded, adopted),
		"it replaces the members once more and signals the relays once more",
	)
}

// exclusive tells whether the record of a swap is this run's alone. It is not when another writer's record ended the
// mark (version zero) or this record ended an unannounced change of another writer (adopted): the set may then hold
// more than the source.
func exclusive(rep *segments.Report, adopted bool) bool { return rep.MetaWritten != 0 && !adopted }

// stampOf is the record that rep names, at version.
func stampOf(rep *segments.Report, version int64) recordPoint {
	return recordPoint{epoch: rep.MetaEpoch, version: version}
}

// recordFailure is the error of a record that failed after a swap that is done. A failure that recordHint names is
// returned as it is: the generic hint would add "run the same command again", which swaps once more.
func (s *session) recordFailure(ctx context.Context, err error) error {
	advised := s.recordHint(err)
	if _, own := errors.AsType[*hinted](advised); own {
		return advised
	}

	return s.hint(ctx, advised)
}

// recordHint adds the state and the next step to the failure of the record that follows a swap that is done: the
// members and the version key are written.
func (s *session) recordHint(err error) error {
	switch {
	case errors.Is(err, segments.ErrWriterRunning):
		return &hinted{err: err, lines: []string{
			"state: the members and the version key are written, the metadata record is not: another writer holds the lock",
			"next: run the same command again when the other writer has ended, it does the round once more",
		}}
	case errors.Is(err, segments.ErrMetaUnreadable):
		return &hinted{err: err, lines: []string{
			"state: the members and the version key are written, the metadata record is not: it could not be read",
			"next: run: " + s.bumpCommand() + " (it records the change and signals the relays once)",
		}}
	}

	return err
}

// unmarkTimeout bounds the detached cleanup that clears a pending mark after a cancelled swap attempt.
const unmarkTimeout = 10 * time.Second

// unmark takes the mark of an import that changed nothing away. The error of the import stays the main error; a
// cleanup that failed is added to it with the state and the next step, and is the error itself when the import had
// none.
func (s *session) unmark(ctx context.Context, writer *segments.Writer, mark segmentpending.Mark, main error) error {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unmarkTimeout)
	defer cancel()

	err := segmentpending.Unmark(cleanCtx, writer, s.target.Name, mark)
	if err == nil {
		return main
	}

	again := "next: run the same command again, it announces the mark"
	bump := s.bumpCommand()
	allowed := s.bumpAllowed(cleanCtx) == nil // bump is named only where it will run: it refuses some states

	switch {
	case errors.Is(main, segmentadmin.ErrEmptyInput) && allowed:
		// the same command fails the same way: only bump announces the mark
		again = "next: run: " + bump + " (it announces the mark; the same command again is refused as before)"
	case errors.Is(main, segmentadmin.ErrEmptyInput):
		// bump refuses now (the store does not answer): the same command is refused as before, so it is not named
		again = "next: when the store answers again, run: " + bump +
			" (it announces the mark; the same command again is refused as before)"
	case allowed:
		again += "; or run: " + bump
	}

	lines := []string{
		"state: a pending mark is left on the segment, because clearing it failed: the next call announces it",
		again,
	}

	if main == nil {
		main = err
	}

	return &hinted{err: main, lines: lines}
}

// recordFingerprint stores the fingerprint of the source next to the live set, where the next sync round reads it. The
// value is the fingerprint with the epoch and the version of the metadata that this run's own record produced (the ones
// it read under its lock when it wrote nothing; zero means the metadata does not exist), see
// [segmentadmin.FingerprintStamp]. The round skips its work only when the metadata still has that epoch and version and
// holds no pending mark, so a record that was lost and created again never matches, and a change by any
// other writer, finished or not, makes the stamp stale: a late write never claims input for members that another
// writer set, whatever its order with that writer, and no fence is needed on the write. A swap whose record is not
// this run's alone (version zero) records nothing, and says so on stderr and exits 0: the only cost is that the next
// round does its work again. A store that fails is an error; again says what the same command does then.
func (s *session) recordFingerprint(
	ctx context.Context, fingerprint string, point recordPoint, known bool, again string,
) error {
	if fingerprint == "" {
		return nil
	}

	if !known || point.epoch == "" { // a record with no epoch has no identity to tie the stamp to
		return s.warnUnrecorded()
	}

	err := s.putFingerprint(ctx, segmentadmin.FingerprintStamp(point.epoch, point.version, fingerprint))
	if err != nil {
		lines := []string{
			"state: the members, the version key and the metadata are written, the fingerprint of the source is not",
			"next: run the same command again, " + again,
		}

		return &hinted{err: fmt.Errorf("record the fingerprint: %w", err), lines: lines}
	}

	return nil
}

// warnUnrecorded says that the import is done and its fingerprint is not recorded.
func (s *session) warnUnrecorded() error {
	//nolint:errcheck // best-effort CLI error/warning write
	_, _ = io.WriteString(s.warn,
		"warning: the import is done (the members, the metadata and the signal are written), "+
			"but the fingerprint of the source was not recorded: the segment changed after the import\n"+
			"state: no fingerprint of this source is stored\n"+
			"next: nothing to repair; the next sync of this source does its work again\n")

	return nil
}

// diffIn writes the difference between the store and src, as the writer decides.
func (cmd *ImportCmd) diffIn(ctx context.Context, sess *session, src segmentadmin.Source, fingerprint string) error {
	rep, err := sess.diff(ctx, &diffOptions{
		Segment: cmd.Segment, Batch: cmd.BatchSize, AllowEmpty: cmd.AllowEmpty, DryRun: cmd.DryRun,
	}, src, fingerprint)
	if rep != nil {
		reportErr := sess.reportWrite(ctx, cmd.Segment, verbImport, rep)
		if err == nil {
			err = reportErr
		}
	}

	return wrapErr(sess.hint(ctx, err))
}

// diff makes the segment the ids of src through the writer. The fingerprint of the members that were there is removed
// under the lock once the whole input is read, before the first write, and only when a member is to be written (an
// input equal to the members leaves it as it was; a dry run writes nothing, and an input that cannot be read changes
// nothing, so both keep it), so that no change that is left half done, and no
// import of another input, leaves a fingerprint that does not describe the members. A source that has a fingerprint
// gets it recorded where a swap records it, once the members are written: a crash in between makes the next sync
// write nothing and record it. Two importers of one segment at the same time are refused by the lock for the members;
// the fingerprint itself is written conditionally (see [session.recordFingerprint]), so a late write cannot claim input
// for members that another writer set.
func (s *session) diff(
	ctx context.Context, opts *diffOptions, src segmentadmin.Source, fingerprint string,
) (*segments.Report, error) {
	writer, err := s.writer(opts.Batch)
	if err != nil {
		return nil, err
	}

	var calls []segments.CallOption

	// under the lock, once the whole input is read: an input that cannot be read leaves the fingerprint as it was
	calls = append(calls, segmentpending.BeforeWrite(writer, func(ctx context.Context) error {
		unlinkErr := s.forgetFingerprint(ctx)
		if unlinkErr != nil {
			return fmt.Errorf("forget the fingerprint: %w", unlinkErr)
		}

		return nil
	}))

	if opts.AllowEmpty {
		calls = append(calls, segments.WithAllowEmpty())
	}

	if opts.DryRun {
		calls = append(calls, segments.WithDryRun())
	}

	rep, err := writer.SetFrom(ctx, opts.Segment, idStream(src), calls...)
	if err != nil {
		return rep, fmt.Errorf("set the members: %w", err)
	}

	if opts.DryRun || fingerprint == "" {
		return rep, nil
	}

	// a call that wrote nothing has no version of its own: the one it read under its lock is the state it looked at
	version := rep.MetaWritten
	if version == 0 {
		version = rep.MetaSeen
	}

	return rep, s.recordFingerprint(
		ctx, fingerprint, stampOf(rep, version), true, "it writes nothing and records the fingerprint",
	)
}

func (cmd *ImportCmd) openObjects(
	ctx context.Context, sess *session, deps *Deps, opts segmentadmin.ReaderOptions,
) (*segmentadmin.ObjectStream, error) {
	source, err := objectSource(ctx, sess, cmd.From, cmd.SourceConnection, cmd.MaxObjects, deps)
	if err != nil {
		return nil, err
	}

	stream, err := source.Open(ctx, "", opts)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}

	return stream, nil
}
