package segment

import (
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// AddCmd adds ids.
type AddCmd struct {
	Common `embed:""`

	From    string        `help:"${helpSegFrom}" name:"from"`
	IDs     []string      `arg:""                help:"${helpSegIDs}"     name:"id"       optional:""`
	LockTTL time.Duration `default:"1m"          help:"${helpSegLockTTL}" name:"lock-ttl"`

	BatchSize   int  `default:"1000"           help:"${helpSegBatch}"       name:"batch-size"`
	Concurrency int  `default:"4"              help:"${helpSegConcurrency}" name:"concurrency"`
	Verbose     bool `help:"${helpSegVerbose}" name:"verbose"`
}

// RemoveCmd removes ids.
type RemoveCmd struct {
	Common `embed:""`

	From    string        `help:"${helpSegFrom}" name:"from"`
	IDs     []string      `arg:""                help:"${helpSegIDs}"     name:"id"       optional:""`
	LockTTL time.Duration `default:"1m"          help:"${helpSegLockTTL}" name:"lock-ttl"`

	BatchSize   int  `default:"1000"           help:"${helpSegBatch}"       name:"batch-size"`
	Concurrency int  `default:"4"              help:"${helpSegConcurrency}" name:"concurrency"`
	Verbose     bool `help:"${helpSegVerbose}" name:"verbose"`
}

// editArgs are what an add or a remove works on.
type editArgs struct {
	com     *Common
	from    string
	ids     []string
	lockTTL time.Duration
	batch   int
	workers int
	verbose bool
	remove  bool
}

// applied is what a write gave back: the report, which is set after a partial write too, and the error.
type applied struct {
	rep *segments.Report
	err error
}

// Run adds the ids.
func (cmd *AddCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	args := &editArgs{com: &cmd.Common, from: cmd.From, ids: cmd.IDs, lockTTL: cmd.LockTTL, batch: cmd.BatchSize,
		workers: cmd.Concurrency, verbose: cmd.Verbose}

	return edit(ctx, args, parent.Debug, streams, deps)
}

// Run removes the ids.
func (cmd *RemoveCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	args := &editArgs{com: &cmd.Common, from: cmd.From, ids: cmd.IDs, lockTTL: cmd.LockTTL, batch: cmd.BatchSize,
		workers: cmd.Concurrency, verbose: cmd.Verbose, remove: true}

	return edit(ctx, args, parent.Debug, streams, deps)
}

// edit changes the members through the writer, so that the metadata and the pending mark agree with an import.
func edit(ctx context.Context, args *editArgs, debug bool, streams *helper.Streams, deps *Deps) error {
	com, remove := args.com, args.remove

	src, closeSrc, err := input(ctx, args.from, args.ids, deps, segmentadmin.ReaderOptions{})
	if err != nil {
		return wrapErr(err)
	}
	defer closeSrc()

	sess, err := open(ctx, com, debug, streams, deps)
	if err != nil {
		return wrapErr(err)
	}
	defer sess.close()

	sess.lockTTL = args.lockTTL
	sess.concurrency = args.workers

	batch := args.batch
	if sess.res.conn.Cloud.DynamoDB() != nil { // the locked write keeps the batches and the one worker of its store
		batch, sess.concurrency = 0, 0
	}

	writer, err := sess.writer(batch)
	if err != nil {
		return wrapErr(err)
	}

	verb := verbAdd
	if remove {
		verb = verbRemove
	}

	res := apply(ctx, sess, args, writer, src)
	rep, err := res.rep, res.err

	if rep != nil {
		reportErr := sess.reportWrite(ctx, com.Segment, verb, rep)
		if err == nil {
			err = reportErr
		}
	}

	return wrapErr(sess.hint(ctx, err))
}

// apply writes the ids. A store that can write without a lock gets the streamed calls: batches of --batch-size ids,
// --concurrency of them at once, no lock while they run. DynamoDB cannot, so it keeps the locked call.
func apply(
	ctx context.Context, sess *session, args *editArgs, writer *segments.Writer, src *inputSource,
) applied {
	name, ids := args.com.Segment, idStream(src)

	var opts []segments.CallOption

	locked := sess.res.conn.Cloud.DynamoDB() != nil
	if args.verbose && !locked {
		opts = append(opts, segments.WithOnBatch(func(res segments.BatchResult) {
			errlog.Debug(
				ctx,
				"Fprintf",
				errlog.Err(
					fmt.Fprintf(sess.out, "batch: %d\nsize: %d\npresent: %d\nmissing: %d\nfailed: %t\n", res.Index,
						res.Size, res.Present, res.Missing, res.Err != nil),
				),
			)
		}))
	}

	var res applied

	switch {
	case locked && args.remove:
		res.rep, res.err = writer.RemoveFrom(ctx, name, ids)
	case locked:
		res.rep, res.err = writer.AddFrom(ctx, name, ids)
	case args.remove:
		res.rep, res.err = writer.RemoveStream(ctx, name, ids, opts...)
	default:
		res.rep, res.err = writer.AddStream(ctx, name, ids, opts...)
	}

	return res
}
