package segment

import (
	"context"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// AddCmd adds ids.
type AddCmd struct {
	Common `embed:""`

	From    string        `help:"${helpSegFrom}" name:"from"`
	IDs     []string      `arg:""                help:"${helpSegIDs}"     name:"id"       optional:""`
	LockTTL time.Duration `default:"1m"          help:"${helpSegLockTTL}" name:"lock-ttl"`
}

// RemoveCmd removes ids.
type RemoveCmd struct {
	Common `embed:""`

	From    string        `help:"${helpSegFrom}" name:"from"`
	IDs     []string      `arg:""                help:"${helpSegIDs}"     name:"id"       optional:""`
	LockTTL time.Duration `default:"1m"          help:"${helpSegLockTTL}" name:"lock-ttl"`
}

// Run adds the ids.
func (cmd *AddCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	args := &editArgs{com: &cmd.Common, from: cmd.From, ids: cmd.IDs, lockTTL: cmd.LockTTL}

	return edit(ctx, args, parent.Debug, streams, deps)
}

// Run removes the ids.
func (cmd *RemoveCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	args := &editArgs{com: &cmd.Common, from: cmd.From, ids: cmd.IDs, lockTTL: cmd.LockTTL, remove: true}

	return edit(ctx, args, parent.Debug, streams, deps)
}

// editArgs are what an add or a remove works on.
type editArgs struct {
	com     *Common
	from    string
	ids     []string
	lockTTL time.Duration
	remove  bool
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

	writer, err := sess.writer(0)
	if err != nil {
		return wrapErr(err)
	}

	var rep *segments.Report

	verb := verbAdd

	if remove {
		verb = verbRemove
		rep, err = writer.RemoveFrom(ctx, com.Segment, idStream(src))
	} else {
		rep, err = writer.AddFrom(ctx, com.Segment, idStream(src))
	}

	if rep != nil {
		reportErr := sess.reportWrite(ctx, com.Segment, verb, rep)
		if err == nil {
			err = reportErr
		}
	}

	return wrapErr(sess.hint(ctx, err))
}
