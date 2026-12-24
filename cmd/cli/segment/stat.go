package segment

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// StatCmd shows a segment.
type StatCmd struct {
	Common `embed:""`

	ScanLimit int `default:"100000" help:"${helpSegScan}" name:"scan-limit"`
}

// Run shows the segment.
func (cmd *StatCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	sess, err := open(ctx, &cmd.Common, parent.Debug, streams, deps)
	if err != nil {
		return wrapErr(err)
	}
	defer sess.close()

	var stats *segmentadmin.Stats

	if sess.plain != nil {
		stats, err = sess.plainStats(ctx, cmd.ScanLimit)
	} else {
		stats, err = segmentadmin.Stat(ctx, sess.store, sess.target, cmd.ScanLimit)
	}

	if err != nil {
		return wrapErr(err)
	}

	count := strconv.FormatInt(stats.Count, 10)
	if stats.AtLeast {
		count = "at least " + count
	}

	lines := []string{"segment: " + cmd.Segment, fmt.Sprintf("exists: %t", stats.Exists), "members: " + count}
	if sess.target.VersionKey != "" {
		lines = append(lines, "version: "+orNone(stats.Version, stats.HasVersion))
	}

	if stats.LockHeld {
		lines = append(lines, "import lock: held, ttl "+stats.LockTTL.String())
	}

	if stats.TTL > 0 {
		lines = append(lines, "ttl: "+stats.TTL.String())
	}

	lines, err = sess.metaLines(ctx, lines)
	if err != nil {
		return wrapErr(err)
	}

	_, err = fmt.Fprintln(sess.out, strings.Join(lines, "\n"))
	if err != nil {
		return fmt.Errorf("write the result: %w", err)
	}

	return nil
}

func orNone(val string, ok bool) string {
	if !ok {
		return "none"
	}

	return val
}

// metaLines adds the metadata that the writer recorded (see segments.Meta), when there is any: the version, the time of
// the last change in UTC, the members, the layout, the mode and the pending mark.
func (s *session) metaLines(ctx context.Context, lines []string) ([]string, error) {
	meta, found, err := readMeta(ctx, s.seg, metaKey(s.res.prefix, s.target.Name))

	switch {
	case errors.Is(err, segments.ErrUnsupportedFormat):
		lines = append(lines, "meta format: "+meta.FormatLabel()+" (unsupported)")
	case errors.Is(err, segments.ErrBadMeta):
		return append(lines, "meta: unreadable"), nil
	case errors.Is(err, segmentadmin.ErrWrongType):
		return nil, s.hint(ctx, fmt.Errorf("%w: %s: %w", segments.ErrMetaKeyType,
			metaKey(s.res.prefix, s.target.Name), err))
	case err != nil:
		return nil, fmt.Errorf("metadata: %w", err)
	case found:
		lines = append(lines, "meta version: "+strconv.FormatInt(meta.Version, 10),
			"meta updatedAt: "+meta.UpdatedAt.UTC().Format(time.RFC3339))

		if meta.Epoch != "" {
			lines = append(lines, "meta epoch: "+meta.Epoch)
		}

		if meta.HasMembers {
			lines = append(lines, "meta members: "+strconv.FormatInt(meta.Members, 10))
		}

		lines = append(lines, "meta layout: "+string(meta.Layout), "meta mode: "+string(meta.Mode),
			"meta format: "+meta.FormatLabel())

		if meta.Normalize != "" {
			lines = append(lines, "meta normalize: "+meta.Normalize)
		}

		if meta.HasMaxIDBytes {
			lines = append(lines, "meta maxIdBytes: "+strconv.Itoa(meta.MaxIDBytes))
		}

		if meta.Writer != "" {
			lines = append(lines, "meta writer: "+meta.Writer)
		}
	}

	if meta.Pending != "" {
		lines = append(lines, "meta pending: "+meta.Pending)
	}

	return lines, nil
}
