package segment

import (
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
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
	rep, err := segmentadmin.Import(ctx, sess.store, sess.target, src, segmentadmin.ImportOptions{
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

	return wrapErr(err)
}

// diffOptions are the settings of a diff import.
type diffOptions struct {
	Segment    string
	Batch      int
	AllowEmpty bool
	DryRun     bool
}

// diff makes the segment the ids of src through the writer. The fingerprint of the members that were there is removed
// before the first write (a dry run writes nothing, so it keeps it), so that no change that is left half done, and no
// import of another input, leaves a fingerprint that does not describe the members. A source that has a fingerprint
// gets it recorded where a swap records it, once the members are written: a crash in between makes the next sync
// write nothing and record it. Two importers at the same time are not supported (see the user guide): the lock of the
// writer covers the members and not this key.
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

	if !opts.DryRun {
		_, _, err = s.store.Unlink(ctx, keys.Source)
		if err != nil {
			return nil, fmt.Errorf("forget the fingerprint: %w", err)
		}
	}

	var calls []segments.CallOption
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

	err = s.store.SetValue(ctx, keys.Source, fingerprint)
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
