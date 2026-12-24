package segments

import (
	"context"
	"fmt"
	"iter"
	"maps"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// Set makes the members of the segment exactly the given list: it reads what the store holds, compares, and sends
// only what differs, under the lock of the segment. The same list again writes nothing and announces nothing. The
// Report is nil only for a call that was refused before it touched the store (see [Report]).
//
// Errors (errors.Is): [ErrUnknownSegment], [ErrEmptyInput], [ErrReadOnly], [ErrNoPermission], [ErrWriterRunning],
// [ErrLockLost],
// [ErrStore], [ErrPartial], [ErrNotAnnounced], [ErrMetaNotWritten], [ErrMetaUnreadable], [ErrMetaKeyType],
// [ErrBadReply].
func (w *Writer) Set(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	return w.setHeld(ctx, name, segmentadmin.NewSliceSource(members), opts, nil)
}

// SetFrom is [Writer.Set] for an input that streams the members. An input that yields an error ends the call with it,
// except [Reject], which counts a line that holds no id.
//
// Errors: as [Writer.Set], and the error of the input.
func (w *Writer) SetFrom(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	src := newSeqSource(members)
	defer src.stop()

	return w.setHeld(ctx, name, src, opts, nil)
}

// setHeld is the one path of a full write: [Writer.Set], [Writer.SetFrom] and [Diff.Apply]. A held diff (not nil) is
// checked under the lock, once the store has been read again, and a plan that differs is refused before any write.
func (w *Writer) setHeld(
	ctx context.Context, name string, src source, opts []CallOption, held *Diff,
) (*Report, error) {
	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	r.held = held

	ctx, err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	//nolint:errcheck // best-effort lock release during teardown
	defer func() { _ = r.unlock(ctx) }() // also when the source panics: the lock does not stay until its ttl

	err = r.execute(ctx, src)

	return r.rep, r.lostErr(err)
}

// Add adds members to the segment and leaves the others as they are. The list is in memory, so the store judges the
// final list once, before the first write, as it does for [Writer.Set]: a list that would not fit (a store with a
// limit on the size of a segment) is refused whole, and nothing is written. The Report is as for [Writer.Set].
//
// Errors: as [Writer.Set].
func (w *Writer) Add(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	return w.change(ctx, name, segmentadmin.NewSliceSource(members), false, opts, members)
}

// AddFrom is [Writer.Add] for an input that streams the members (see [Writer.SetFrom]).
//
// Errors: as [Writer.SetFrom].
func (w *Writer) AddFrom(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	src := newSeqSource(members)
	defer src.stop()

	return w.change(ctx, name, src, false, opts, nil)
}

// Remove takes members out of the segment and leaves the others as they are. The Report is as for [Writer.Set].
// An id whose normalized length exceeds [WithMaxIDBytes] returns [ErrIDTooLong] without modifying the store.
//
// Errors: as [Writer.Set], and [ErrIDTooLong].
func (w *Writer) Remove(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	_, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	for _, id := range members {
		_, _, tooLong := resolver.KeyWithin(w.cfg.normalize.resolver(), id, w.cfg.maxID)
		if tooLong {
			return nil, fmt.Errorf("remove: %w (%d bytes)", ErrIDTooLong, w.cfg.maxID)
		}
	}

	return w.change(ctx, name, segmentadmin.NewSliceSource(members), true, opts, nil)
}

// RemoveFrom is [Writer.Remove] for an input that streams the members (see [Writer.SetFrom]).
//
// Errors: as [Writer.SetFrom], and [ErrIDTooLong].
func (w *Writer) RemoveFrom(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	src := newSeqSource(members)
	defer src.stop()

	return w.change(ctx, name, src, true, opts, nil)
}

// change applies a list that is added or removed in batches. listed is the list of an in-memory add, which the store
// can judge before the first write; a streaming call (nil) cannot know its final size.
func (w *Writer) change(
	ctx context.Context, name string, src source, remove bool, opts []CallOption, listed []string,
) (*Report, error) {
	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	ctx, err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	//nolint:errcheck // best-effort lock release during teardown
	defer func() { _ = r.unlock(ctx) }()

	err = r.checkList(ctx, listed)
	if err != nil {
		return r.rep, r.lostErr(err)
	}

	err = r.applyAll(ctx, src, remove)

	return r.rep, r.lostErr(err)
}

// checkList asks the store, once and before the first write, whether the members that remain after an in-memory add
// fit: the members of the store plus the accepted ids of the list. A list that does not fit is refused whole.
func (r *run) checkList(ctx context.Context, listed []string) error {
	if r.call.dryRun || len(listed) == 0 {
		return nil
	}

	adds := make(map[string]struct{}, len(listed))

	for _, member := range listed {
		id, reason := r.writer.accept(r.seg, &segmentadmin.Record{ID: member})
		if reason == "" {
			adds[id] = struct{}{}
		}
	}

	if len(adds) == 0 {
		return nil
	}

	none := func(func(string) bool) {}

	err := r.writer.store.Check(ctx, &r.seg.ref, maps.Keys(adds), none)
	if err != nil {
		return fmt.Errorf("check the members: %w", err)
	}

	return nil
}
