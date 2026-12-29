package segments

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// statLimit is the most member keys that [Writer.Stat] counts of a keys layout segment.
const statLimit = 100_000

// errStopped ends a scan whose reader stopped.
var errStopped = errors.New("stopped")

// Stats is what [Writer.Stat] tells of a segment.
type Stats struct {
	// Version is the value of the version key; HasVersion is false when there is none.
	Version string
	// Meta is the metadata; HasMeta is false when no change was made through a writer.
	Meta Meta
	// Count is the number of members; AtLeast says that it is a lower bound (a keys layout segment is counted by SCAN
	// up to a limit).
	Count int64
	// AtLeast tells that Count stopped at its limit.
	AtLeast bool
	// HasVersion tells that the version key exists.
	HasVersion bool
	// HasMeta tells that the metadata exists.
	HasMeta bool
}

// Contains tells for each id whether it is a member of the segment, in one round trip to the store, for both layouts.
// The ids are normalised as the relay does before a lookup, with the same function, and an id that the relay would not
// look up (not valid UTF-8 under a normalising segment) is not a member. An id whose normalized length exceeds
// [WithMaxIDBytes] returns [ErrIDTooLong]. Rules that only refuse a write (a control character) do not apply: a member
// that exists is found. The answers are in the order of the ids.
//
// Errors: [ErrUnknownSegment], [ErrIDTooLong], [ErrStore], [ErrBadReply].
func (w *Writer) Contains(ctx context.Context, name string, ids ...string) ([]bool, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	out := make([]bool, len(ids))
	asked := make([]string, 0, len(ids))
	slot := make([]int, 0, len(ids))

	for i, id := range ids {
		key, ok, tooLong := w.lookupKey(seg, id)
		if tooLong {
			return nil, fmt.Errorf("contains: %w (%d bytes)", ErrIDTooLong, w.cfg.maxID)
		}

		if !ok {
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

// lookupKey is the id that the relay would ask the store for, whether it asks, and whether it exceeded the writer's
// maxID bound: the same normalisation, the same bound on the length, and no lookup of the bare prefix of a keys layout
// segment. It does not apply the rules that refuse an id on a write (a control character, say), so a member that
// exists is found. The keys that the writer keeps next to the members of a keys layout segment are never members.
func (w *Writer) lookupKey(seg *segment, id string) (string, bool, bool) {
	key, ok, tooLong := resolver.KeyWithin(w.cfg.normalize.resolver(), id, w.cfg.maxID)

	switch {
	case tooLong:
		return "", false, true
	case !ok:
		return "", false, false
	case key == "" && seg.ref.Layout == LayoutKeys, seg.reservedMember(key):
		return "", false, false
	}

	return key, true, false
}

// Members iterates over the member ids of the segment with a cursor (SSCAN for a set, SCAN for member keys: never
// SMEMBERS or KEYS), a page at a time, so memory stays bounded whatever the size. The error, if any, ends the
// iteration as its last item. A member may come twice when the segment changes during the scan, and when a scan that
// was interrupted (a failover, a moved slot, a lost connection) starts again. Stop the iteration
// with break; the scan stops with it.
//
// Errors: [ErrUnknownSegment], [ErrStore].
func (w *Writer) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		seg, err := w.segment(name)
		if err != nil {
			yield("", err)

			return
		}

		err = segmentadmin.ReadScan(ctx, func() error {
			return w.store.Scan(ctx, &seg.ref, func(ids []string) error {
				for _, id := range ids {
					if !yield(id, nil) {
						return errStopped
					}
				}

				return nil
			})
		})
		if err != nil && !errors.Is(err, errStopped) {
			yield("", fmt.Errorf("read the members: %w", err))
		}
	}
}

// Stat reads the number of members, the version key and the metadata of a segment.
//
// Errors: [ErrUnknownSegment], [ErrStore], [ErrMetaUnreadable], [ErrBadMeta].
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

	meta, found, err := w.store.Meta(ctx, seg.metaKey)
	if err != nil {
		if errors.Is(err, ErrUnsupportedFormat) {
			out.Meta, out.HasMeta = meta, found

			return out, fmt.Errorf("stat: %w", err)
		}

		if errors.Is(err, segmentadmin.ErrWrongType) {
			return nil, seg.unreadable("stat", err)
		}

		return nil, fmt.Errorf("stat: %w", err) // the store names the read once
	}

	out.Meta, out.HasMeta = meta, found

	return out, nil
}
