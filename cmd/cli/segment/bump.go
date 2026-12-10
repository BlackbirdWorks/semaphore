package segment

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

var (
	// ErrLookupBump is the failure of bump for a lookup segment that has no version.key and nothing to repair: no key is
	// watched by a relay for it, and its metadata is complete, so there is nothing to write.
	ErrLookupBump = errors.New(
		"nothing to bump: no relay watches a key of this lookup segment (it has no version.key) and its metadata is " +
			"complete; cached answers expire by the LRU TTL")
)

// BumpCmd bumps the version key of a segment.
type BumpCmd struct {
	Common `embed:""`
}

// bumpAllowed decides whether bump has something to write. A segment with a version key is bumped, a lookup segment
// too: bump is an explicit action of the operator, which the relay sees at once. A snapshot segment without one is
// bumped through the metadata version, which relays that follow it read. A lookup segment with no version key
// has no key that a relay watches: bump only repairs its metadata, when a pending mark or a missing record says so.
func (s *session) bumpAllowed(ctx context.Context) error {
	if s.target.VersionKey != "" {
		return nil
	}

	if s.res.def.Mode != flagspec.SegmentModeLookup {
		return nil // a snapshot segment without a version key: relays follow the version of the metadata
	}

	meta, found, err := segments.ReadMeta(ctx, s.seg, segments.MetaKey(s.res.prefix, s.target.Name))

	switch {
	case errors.Is(err, segments.ErrBadMeta):
		return nil // an unreadable record is rewritten
	case err != nil:
		return wrapErr(fmt.Errorf("metadata: %w", err))
	case !found, meta.Pending != "":
		return nil
	}

	return fmt.Errorf("%w: %w", helper.ErrUsage, ErrLookupBump)
}

// Run bumps the version key.
func (cmd *BumpCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	sess, err := open(ctx, &cmd.Common, parent.Debug, streams, deps)
	if err != nil {
		return wrapErr(err)
	}
	defer sess.store.Close()

	err = sess.bumpAllowed(ctx)
	if err != nil {
		return err
	}

	writer, err := sess.writer(0)
	if err != nil {
		return wrapErr(err)
	}

	rep, err := writer.Bump(ctx, cmd.Segment)
	if err != nil {
		return wrapErr(sess.hint(ctx, err))
	}

	text := "segment: " + cmd.Segment + "\n"
	if rep.Version != "" {
		text += "version: " + rep.Version + "\n"
	}

	text += fmt.Sprintf("meta version: %d\n", rep.MetaVersion)

	if rep.Version == "" && sess.res.def.Mode != flagspec.SegmentModeLookup {
		text += "note: the SDK metadata version was raised; relays that follow it pull again within their refresh interval\n"
	}

	_, err = io.WriteString(sess.out, text)
	if err != nil {
		return fmt.Errorf("write the result: %w", err)
	}

	return nil
}
