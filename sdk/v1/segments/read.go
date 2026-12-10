package segments

import (
	"context"
	"errors"
	"fmt"
	"iter"
)

// errStopped ends a scan whose reader stopped.
var errStopped = errors.New("stopped")

// Stats is what [Writer.Stat] tells of a segment.
type Stats struct {
	// Meta is the metadata, nil when no change was made through a writer.
	Meta *Meta
	// Version is the value of the version key, empty when there is none.
	Version string
	// Count is the number of members; AtLeast says that it is a lower bound (a keys layout segment is counted by SCAN
	// up to a limit).
	Count int64
	// AtLeast tells that Count stopped at its limit.
	AtLeast bool
	// HasVersion tells that the version key exists.
	HasVersion bool
}

// statLimit is the most member keys that [Writer.Stat] counts of a keys layout segment.
const statLimit = 100_000

// Contains tells for each id whether it is a member of the segment, in one round trip to the store, for both layouts.
// The ids are normalised as the relay does before a lookup, with the same function: an id that the relay would
// reject (not valid UTF-8 under a normalising segment, too long, with a control character) is not a member. The
// answers are in the order of the ids.
func (w *Writer) Contains(ctx context.Context, name string, ids ...string) ([]bool, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	out := make([]bool, len(ids))
	asked := make([]string, 0, len(ids))
	slot := make([]int, 0, len(ids))

	for i, id := range ids {
		key, reason := w.accept(seg, &Record{ID: id})
		if reason != "" {
			continue
		}

		asked = append(asked, key)
		slot = append(slot, i)
	}

	if len(asked) == 0 {
		return out, nil
	}

	found, err := w.store.Contains(ctx, &seg.ref, asked)
	if err != nil {
		return nil, fmt.Errorf("look up: %w", err)
	}

	if len(found) != len(asked) {
		return nil, fmt.Errorf("%w: the store answered %d of %d ids", ErrBadReply, len(found), len(asked))
	}

	for i, at := range slot {
		out[at] = found[i]
	}

	return out, nil
}

// Members iterates over the member ids of the segment with a cursor (SSCAN for a set, SCAN for member keys: never
// SMEMBERS or KEYS), a page at a time, so memory stays bounded whatever the size. The error, if any, ends the
// iteration as its last item. A member may come twice when the segment changes during the scan. Stop the iteration
// with break; the scan stops with it.
func (w *Writer) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		seg, err := w.segment(name)
		if err != nil {
			yield("", err)

			return
		}

		err = w.store.Scan(ctx, &seg.ref, func(ids []string) error {
			for _, id := range ids {
				if !yield(id, nil) {
					return errStopped
				}
			}

			return nil
		})
		if err != nil && !errors.Is(err, errStopped) {
			yield("", fmt.Errorf("read the members: %w", err))
		}
	}
}

// Stat reads the number of members, the version key and the metadata of a segment.
func (w *Writer) Stat(ctx context.Context, name string) (*Stats, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	out := &Stats{}

	out.Count, out.AtLeast, err = w.store.Count(ctx, &seg.ref, statLimit)
	if err != nil {
		return nil, fmt.Errorf("count the members: %w", err)
	}

	if seg.versionKey != "" {
		out.Version, out.HasVersion, err = w.store.Value(ctx, seg.versionKey)
		if err != nil {
			return nil, fmt.Errorf("read the version key: %w", err)
		}
	}

	meta, found, err := ReadMeta(ctx, w.store, seg.metaKey)
	if err != nil {
		return nil, err
	}

	if found {
		out.Meta = &meta
	}

	return out, nil
}
