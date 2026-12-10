package segment

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	// fenceTTL is the life of the lock that a fenced write holds: one metadata read and one write.
	fenceTTL = time.Minute
	// fenceTokenBytes is the size of the token of that lock.
	fenceTokenBytes = 16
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
	AllowEmpty       bool          `help:"${helpSegEmpty}" name:"allow-empty"`
	DryRun           bool          `help:"${helpSegDry}"   name:"dry-run"`
	Diff             bool          `help:"${helpSegDiff}"  name:"diff"`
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
		defer sess.store.Close()

		stream, err := cmd.openObjects(ctx, sess, deps, opts)
		if err != nil {
			return wrapErr(err)
		}
		defer stream.Close()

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
	defer sess.store.Close()

	return cmd.load(ctx, sess, src, "")
}

// load imports src. The keys layout has no swap, so it is always the diff.
func (cmd *ImportCmd) load(ctx context.Context, sess *session, src segmentadmin.Source, fingerprint string) error {
	if cmd.Diff || sess.target.Layout == redissegment.LayoutKeys {
		return cmd.diffIn(ctx, sess, src, fingerprint)
	}

	return cmd.swapIn(ctx, sess, src, fingerprint)
}

// swapIn imports src. The fingerprint of a source that has one is recorded with the swap.
func (cmd *ImportCmd) swapIn(ctx context.Context, sess *session, src segmentadmin.Source, fingerprint string) error {
	rep, err := sess.swap(ctx, src, &segmentadmin.ImportOptions{
		BatchSize: cmd.BatchSize, TempTTL: cmd.TempTTL, AllowEmpty: cmd.AllowEmpty, DryRun: cmd.DryRun,
		Fingerprint: fingerprint,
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
// the writer's own call, which takes no lock, so the two locks are never held in opposite orders: the import lock is
// released before the record takes the writer lock. A process that dies anywhere after the mark leaves a mark that a
// repeat of the command, or a bump, repairs; the record (the version counts up, the members are the true count)
// clears that mark through the code that the writer's own calls use, so that stat and a later diff import never see a
// record that the swap made false. The swap has written the version key; the record does not write it again. A dry run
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
		mark    segments.PendingMark
		marked  bool
		markErr error
	)

	if !opts.DryRun {
		var err error

		writer, err = s.writer(0)
		if err != nil {
			return nil, err
		}

		swapOpts.AfterLock = func(ctx context.Context) error {
			var setErr error

			mark, setErr = writer.MarkPending(ctx, s.target.Name)
			if setErr != nil {
				markErr = setErr

				return fmt.Errorf("%w", setErr)
			}

			marked = true

			return nil
		}
	}

	rep, err := segmentadmin.Import(ctx, s.store, s.target, src, swapOpts)
	if markErr != nil {
		// the members are not touched: nothing was written
		return rep, &hinted{err: markErr, lines: []string{"next: run the same command again"}}
	}

	if rep == nil || !rep.Swapped {
		if marked && !errors.Is(err, segmentadmin.ErrSwapUnknown) {
			err = s.unmark(ctx, writer, mark, err) // the swap changed nothing: the mark would be false for ever
		}

		if err != nil {
			return rep, fmt.Errorf("%w", err)
		}

		return rep, nil
	}

	if err != nil {
		return rep, fmt.Errorf("%w", err) // swapped, not finished: the mark stays for the next call
	}

	recorded, err := writer.Record(ctx, s.target.Name, mark, segments.WithKeyWritten())
	if errors.Is(err, segments.ErrWriterRunning) {
		err = &hinted{err: err, lines: []string{
			"state: the members and the version key are written, the metadata record is not: another writer holds the lock",
			"next: run the same command again when the other writer has ended, it does the round once more",
		}}
	}

	if err != nil {
		return rep, s.hint(ctx, err)
	}

	// version zero: the mark was ended by another writer, who has recorded since, so the set is not this run's alone
	return rep, s.recordFingerprint(ctx, opts.Fingerprint, recorded.MetaVersion, true)
}

// unmark takes the mark of an import that changed nothing away. The error of the import stays the main error; a
// cleanup that failed is added to it with the state and the next step, and is the error itself when the import had
// none.
func (s *session) unmark(ctx context.Context, writer *segments.Writer, mark segments.PendingMark, main error) error {
	err := writer.Unmark(ctx, s.target.Name, mark)
	if err == nil {
		return main
	}

	again := "next: run the same command again, it announces the mark"
	bump := s.command("bump")
	allowed := s.bumpAllowed(ctx) == nil // bump is named only where it will run: it refuses some states

	switch {
	case errors.Is(main, segmentadmin.ErrEmptyInput) && allowed:
		// the same command fails the same way: only bump announces the mark
		again = "next: run: " + bump + " (it announces the mark; the same command again is refused as before)"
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

// recordFingerprint stores the fingerprint of the source next to the live set, where the next sync round reads it. It
// is fenced: the import lock is held again for the write, and the fingerprint is written only when the version of the
// metadata is still the one that this run recorded (a version of zero means nothing was recorded, which fences only
// when strict is set). Another writer that changed the segment since describes the members, not this run, so a late
// fingerprint of this run would be false: it is not written and the error is [ErrFingerprintSuperseded]; the next round
// does its work again.
func (s *session) recordFingerprint(ctx context.Context, fingerprint string, version int64, strict bool) error {
	if fingerprint == "" {
		return nil
	}

	keys, err := segmentadmin.ImportKeys(s.target.Key, "")
	if err != nil {
		return fmt.Errorf("fingerprint key: %w", err)
	}

	err = s.fenced(ctx, version, strict, func() error { return s.store.SetValue(ctx, keys.Source, fingerprint) })
	if err != nil {
		lines := []string{
			"state: the members, the version key and the metadata are written, the fingerprint of the source is not",
			"next: run the same command again, it does the round once more",
		}

		return &hinted{err: fmt.Errorf("record the fingerprint: %w", err), lines: lines}
	}

	return nil
}

// fenced runs write while it holds the lock of the segment and the metadata still has the version that the caller
// recorded.
func (s *session) fenced(ctx context.Context, version int64, strict bool, write func() error) error {
	if version == 0 && !strict {
		return write() // nothing was recorded by this run: there is no version to compare
	}

	token, err := fenceToken()
	if err != nil {
		return err
	}

	ref := &store.Ref{Name: s.target.Name, Key: s.target.Key, Layout: store.Layout(s.target.Layout)}

	held, err := s.seg.Lock(ctx, ref, token, fenceTTL)
	if err != nil {
		return fmt.Errorf("lock: %w", err)
	}

	if !held {
		return ErrFingerprintSuperseded
	}

	defer func() {
		// a lock that is not released ends by its ttl
		_ = s.seg.Unlock(context.WithoutCancel(ctx), ref, token)
	}()

	meta, found, err := segments.ReadMeta(ctx, s.seg, segments.MetaKey(s.res.prefix, s.target.Name))
	if err != nil {
		return fmt.Errorf("metadata: %w", err)
	}

	if !found || meta.Version != version {
		return ErrFingerprintSuperseded
	}

	return write()
}

// fenceToken is the token of the lock that a fenced write holds.
func fenceToken() (string, error) {
	raw := make([]byte, fenceTokenBytes)

	_, err := rand.Read(raw)
	if err != nil {
		return "", fmt.Errorf("lock token: %w", err)
	}

	return hex.EncodeToString(raw), nil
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

// diffOptions are the settings of a diff import.
type diffOptions struct {
	Segment    string
	Batch      int
	AllowEmpty bool
	DryRun     bool
}

// diff makes the segment the ids of src through the writer. The fingerprint of the members that were there is removed
// under the lock once the whole input is read, before the first write, and only when a member is to be written (an
// input equal to the members leaves it as it was; a dry run writes nothing, and an input that cannot be read changes
// nothing, so both keep it), so that no change that is left half done, and no
// import of another input, leaves a fingerprint that does not describe the members. A source that has a fingerprint
// gets it recorded where a swap records it, once the members are written: a crash in between makes the next sync
// write nothing and record it. Two importers of one segment at the same time are refused by the lock for the members,
// but the lock does not cover this key: run one importer for each segment (the user guide says the same).
func (s *session) diff(
	ctx context.Context, opts *diffOptions, src segmentadmin.Source, fingerprint string,
) (*segments.Report, error) {
	writer, err := s.writer(opts.Batch)
	if err != nil {
		return nil, err
	}

	keys, err := segmentadmin.ImportKeys(s.target.Key, "")
	if err != nil {
		return nil, fmt.Errorf("fingerprint: %w", err)
	}

	var calls []segments.CallOption

	// under the lock, once the whole input is read: an input that cannot be read leaves the fingerprint as it was
	calls = append(calls, segments.WithBeforeWrite(func(ctx context.Context) error {
		_, _, unlinkErr := s.store.Unlink(ctx, keys.Source)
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

	rep, err := writer.SetFrom(ctx, opts.Segment, src, calls...)
	if err != nil {
		return rep, fmt.Errorf("set the members: %w", err)
	}

	if opts.DryRun || fingerprint == "" {
		return rep, nil
	}

	err = s.fenced(ctx, rep.MetaVersion, false, func() error { return s.store.SetValue(ctx, keys.Source, fingerprint) })
	if err != nil {
		return rep, fmt.Errorf("record the fingerprint: %w", err)
	}

	return rep, nil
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
