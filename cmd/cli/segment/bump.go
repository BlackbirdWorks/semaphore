package segment

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/flagspec"
)

var (
	// ErrNoVersionKey is the failure of bump for a definition without a version key.
	ErrNoVersionKey = errors.New("the definition has no version.key to bump")
	// ErrLookupBump is the failure of bump for a lookup segment: a relay asks the store for each lookup, so a version
	// key is never written for it, and its cache entries expire by themselves.
	ErrLookupBump = errors.New(
		"a lookup segment is never announced: relays see a change when their cache entries expire")
)

// BumpCmd bumps the version key of a segment.
type BumpCmd struct {
	Common `embed:""`
}

// Run bumps the version key.
func (cmd *BumpCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	sess, err := open(ctx, &cmd.Common, parent.Debug, streams, deps)
	if err != nil {
		return wrapErr(err)
	}
	defer sess.store.Close()

	switch {
	case sess.res.def.Mode == flagspec.SegmentModeLookup:
		return fmt.Errorf("%w: %w", helper.ErrUsage, ErrLookupBump)
	case sess.target.VersionKey == "":
		return fmt.Errorf("%w: %w", helper.ErrUsage, ErrNoVersionKey)
	}

	writer, err := sess.writer(0)
	if err != nil {
		return wrapErr(err)
	}

	rep, err := writer.Bump(ctx, cmd.Segment)
	if err != nil {
		return wrapErr(err)
	}

	_, err = fmt.Fprintf(sess.out, "segment: %s\nversion: %s\nmeta version: %d\n", cmd.Segment, rep.Version,
		rep.MetaVersion)
	if err != nil {
		return fmt.Errorf("write the result: %w", err)
	}

	return nil
}
