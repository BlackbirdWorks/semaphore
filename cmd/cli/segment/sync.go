package segment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// SyncCmd keeps the segment in step with an s3 object or prefix.
type SyncCmd struct {
	Common `embed:""`

	SourceConnection string        `help:"${helpSegSrc}"   name:"source-connection"`
	From             string        `help:"${helpSegFrom}"  name:"from"               required:"true"`
	Format           string        `default:"lines"        enum:"lines,csv"          help:"${helpSegFormat}" name:"format"`
	MaxObjects       int           `default:"1000"         help:"${helpSegMaxObj}"   name:"max-objects"`
	Column           int           `default:"1"            help:"${helpSegColumn}"   name:"column"`
	BatchSize        int           `default:"1000"         help:"${helpSegBatch}"    name:"batch-size"`
	MaxLineBytes     int           `default:"65536"        help:"${helpSegMaxLine}"  name:"max-line-bytes"`
	TempTTL          time.Duration `default:"1h"           help:"${helpSegTTL}"      name:"temp-ttl"`
	LockTTL          time.Duration `default:"1m"           help:"${helpSegLockTTL}"  name:"lock-ttl"`
	Interval         time.Duration `default:"1m"           help:"${helpSegInterval}" name:"interval"`
	AllowEmpty       bool          `help:"${helpSegEmpty}" name:"allow-empty"`
	Diff             bool          `help:"${helpSegDiff}"  name:"diff"`
	Once             bool          `help:"${helpSegOnce}"  name:"once"`
}

// Run checks the source, and imports it when its fingerprint is not the one recorded with the live set. It runs until
// the context ends, or once with --once: then a failed round is the error of the command.
func (cmd *SyncCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	if !isObjectURL(cmd.From) {
		return fmt.Errorf("%w: --from must be s3://<bucket>/<key> or s3://<bucket>/<prefix>/: %w",
			helper.ErrUsage, segmentadmin.ErrObjectURL)
	}

	opts := &segmentadmin.SyncOptions{
		Log:      slogkit.NewTextLogger(streams.Stderr, slog.LevelInfo),
		Interval: cmd.Interval,
		Reader: segmentadmin.ReaderOptions{
			Format: segmentadmin.Format(cmd.Format), Column: cmd.Column, MaxLineBytes: cmd.MaxLineBytes,
		},
		Import: segmentadmin.ImportOptions{
			BatchSize: cmd.BatchSize, TempTTL: cmd.TempTTL, LockTTL: cmd.LockTTL, AllowEmpty: cmd.AllowEmpty,
		},
	}

	err := opts.Validate()
	if err != nil {
		return wrapErr(err)
	}

	reader, err := segmentadmin.NewReader(strings.NewReader(""), opts.Reader)
	if err != nil {
		return wrapErr(err)
	}

	_ = reader

	sess, err := open(ctx, &cmd.Common, parent.Debug, streams, deps)
	if err != nil {
		return wrapErr(err)
	}
	defer sess.close()

	sess.lockTTL = cmd.LockTTL

	_, err = sess.writer(cmd.BatchSize) // validate lock TTL and batch size before starting the loop
	if err != nil {
		return wrapErr(err)
	}

	if cmd.TempTTL < 0 {
		return wrapErr(fmt.Errorf("%w: --temp-ttl must not be negative", segments.ErrBadOptions))
	}

	source, err := objectSource(ctx, sess, cmd.From, cmd.SourceConnection, cmd.MaxObjects, deps)
	if err != nil {
		return wrapErr(err)
	}

	opts.Apply = cmd.apply(sess)

	var rounds segmentadmin.RoundStore = sess.store // the admin port reads what a round needs
	if sess.plain != nil {
		rounds = sess.plainRounds()
	}

	if !cmd.Once {
		return wrapErr(segmentadmin.SyncWith(ctx, rounds, sess.target, source, opts))
	}

	return wrapErr(segmentadmin.SyncRoundWith(ctx, rounds, sess.target, source, opts).Err)
}

// apply is the import of a changed source: the diff or the swap, as an import decides.
func (cmd *SyncCmd) apply(
	sess *session,
) func(ctx context.Context, src segmentadmin.Source, fingerprint string) (*segmentadmin.Report, error) {
	if cmd.Diff || sess.target.Layout == redissegment.LayoutKeys || sess.plain != nil {
		return cmd.applyDiff(sess)
	}

	return func(ctx context.Context, src segmentadmin.Source, fingerprint string) (*segmentadmin.Report, error) {
		return sess.swap(ctx, src, &segmentadmin.ImportOptions{
			BatchSize: cmd.BatchSize, TempTTL: cmd.TempTTL, LockTTL: cmd.LockTTL, AllowEmpty: cmd.AllowEmpty,
			Fingerprint: fingerprint,
		})
	}
}

// applyDiff is the import of a changed source that writes only the difference, for --diff and for the keys layout
// (which has no swap). The segmentadmin report of the round holds the counts of the writer.
func (cmd *SyncCmd) applyDiff(
	sess *session,
) func(ctx context.Context, src segmentadmin.Source, fingerprint string) (*segmentadmin.Report, error) {
	return func(ctx context.Context, src segmentadmin.Source, fingerprint string) (*segmentadmin.Report, error) {
		rep, err := sess.diff(ctx, &diffOptions{
			Segment: cmd.Segment, Batch: cmd.BatchSize, AllowEmpty: cmd.AllowEmpty,
		}, src, fingerprint)

		if errors.Is(err, segments.ErrWriterRunning) {
			// another run holds the lock: a skipped round
			err = fmt.Errorf("%w: %w", segmentadmin.ErrImportRunning, err)
		}

		err = sess.hint(ctx, err)

		if rep == nil {
			return nil, err
		}

		return &segmentadmin.Report{
			Version: rep.Announced, Rejected: segmentadmin.Rejections(rep.Rejected), Read: rep.Read,
			Accepted: rep.Accepted, Added: rep.Added,
			Removed: rep.Removed, Duplicates: rep.Duplicates, Swapped: rep.Swapped,
		}, err
	}
}
