package segments

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

var (
	// ErrStale is returned by [Diff.Apply] when the segment is no longer what the diff was computed from: another
	// writer (or a hand edit) changed the members between [Writer.Diff] and [Diff.Apply], so that applying the diff
	// would not do what it showed. Nothing was written. Compute the diff again and look at it again.
	ErrStale = errors.New(
		"segments: the segment changed since the diff was computed: nothing was written, compute the diff again",
	)
	// ErrApplied is returned by [Diff.Apply] for a diff that was applied already. A diff is applied once: compute a
	// new one to look at what is left to do.
	ErrApplied = errors.New("segments: the diff was applied already: compute a new one")
)

// Diff is what [Writer.Set] would do for a list, computed without writing anything: see [Writer.Diff]. Look at it
// ([Diff.Added], [Diff.Adds], [Diff.Empty]), then call [Diff.Apply] to do it. A Diff holds the list it was made from,
// so it is as large as the list; it is safe for concurrent use, and [Diff.Apply] works once.
type Diff struct {
	writer    *Writer
	gate      chan struct{} // holds a token while one Apply runs: a waiting Apply can stop with its context
	name      string
	mode      Mode
	layout    Layout
	opts      []CallOption
	input     []string
	adds      []string
	removes   []string
	added     int64
	removed   int64
	unchanged int64
	applied   bool
}

// Diff computes what [Writer.Set] would do for the list and writes nothing: it takes no lock, sets no mark and writes
// neither members nor metadata. It only reads (a scan of the segment), so it works against a read-only replica too. A
// list that [Writer.Set] refuses is refused the same way: an empty one is [ErrEmptyInput] unless [WithAllowEmpty] is
// given. The diff holds ids of the segment in normalised form. The call options are those of [Writer.Set] and are kept
// for [Diff.Apply]; [WithDryRun] is of no use here (a diff is a dry run) and [Diff.Apply] always writes.
//
// The ids that the diff shows are what the store holds now. A limit of the store on the size of a segment is
// not checked here: [Diff.Apply] refuses a list that does not fit, before it writes.
//
// Errors: [ErrUnknownSegment], [ErrEmptyInput], [ErrStore], [ErrMetaUnreadable], [ErrMetaKeyType], [ErrBadReply].
func (w *Writer) Diff(ctx context.Context, name string, members []string, opts ...CallOption) (*Diff, error) {
	calls := append(slices.Clone(opts), func(c *callConfig) { c.dryRun = true })

	r, err := w.begin(name, calls)
	if err != nil {
		return nil, err
	}

	err = r.execute(ctx, segmentadmin.NewSliceSource(members))
	if err != nil {
		return nil, err
	}

	diff := &Diff{
		writer: w, name: name, mode: r.seg.mode, layout: r.seg.ref.Layout, opts: slices.Clone(opts),
		input: slices.Clone(members), gate: make(chan struct{}, 1),
		added: r.rep.Added, removed: r.rep.Removed, unchanged: r.rep.Unchanged,
	}

	for id, state := range r.members {
		switch state {
		case stateNew:
			diff.adds = append(diff.adds, id)
		case stateStale:
			diff.removes = append(diff.removes, id)
		}
	}

	slices.Sort(diff.adds)
	slices.Sort(diff.removes)

	return diff, nil
}

// Segment is the name of the segment that the diff was computed for.
func (d *Diff) Segment() string { return d.name }

// Mode is the mode of the segment that the diff was computed for.
func (d *Diff) Mode() Mode { return d.mode }

// Layout is the layout of the segment that the diff was computed for.
func (d *Diff) Layout() Layout { return d.layout }

// Added is the number of members that [Diff.Apply] would add: the same count as [Report.Added] of [Writer.Set].
func (d *Diff) Added() int64 { return d.added }

// Removed is the number of members that [Diff.Apply] would remove: the same count as [Report.Removed].
func (d *Diff) Removed() int64 { return d.removed }

// Unchanged is the number of members that stay: the same count as [Report.Unchanged].
func (d *Diff) Unchanged() int64 { return d.unchanged }

// Empty tells that there is nothing to change: [Diff.Apply] would write no member (it may still announce a change that
// an earlier writer left unannounced, as [Writer.Set] does).
func (d *Diff) Empty() bool { return len(d.adds) == 0 && len(d.removes) == 0 }

// Adds yields the ids that [Diff.Apply] would add, sorted, as the writer stores them (normalised).
func (d *Diff) Adds() iter.Seq[string] { return slices.Values(d.adds) }

// Removes yields the ids that [Diff.Apply] would remove, sorted, as the store holds them.
func (d *Diff) Removes() iter.Seq[string] { return slices.Values(d.removes) }

// Apply does what [Writer.Set] would do for the list of the diff, under the lock of the segment: it reads the store
// again and compares the plan with the diff. When the segment is no longer what the diff showed it returns [ErrStale]
// and writes nothing. Otherwise it writes as [Writer.Set] does for the layout and mode (a lookup segment in place, a
// snapshot segment staged or swapped and announced once), so a diff applied and a [Writer.Set] leave the same state.
// The report is that of [Writer.Set]: nil for a call refused before the store was touched ([ErrApplied], a context that
// ended while it waited). It returns [ErrReadOnly] on a read-only endpoint, [ErrNoPermission] when the ACL of the user
// refuses a command, [ErrLockLost] when the lock was lost, or taken over by another writer, while the call
// ran, [ErrWriterRunning] while another writer holds it, and [ErrApplied] when the diff was applied before.
// Two calls on one diff run one after the other; a call that waits returns the error of its context when that ends.
//
// Errors: [ErrApplied], [ErrStale], and those of [Writer.Set].
//
// Stale means that the members changed. A change of the metadata alone (another writer announced, with no change of
// the members) is not stale: Apply goes on.
//
// When Apply returns [ErrPartial], a second Apply of the same diff does not finish the work: part of the change is
// in the store, so the plan no longer matches the diff and the call returns [ErrStale]. Compute a new diff, review it,
// and apply that one.
//
// Apply does not trust a version that it saved: it reads the store once more under the lock, which costs one more scan
// of the segment. Why: the one check works for a segment that has no metadata (hand-managed keys) as for one that has,
// and a change of the members that did not touch the metadata cannot slip by.
func (d *Diff) Apply(ctx context.Context) (*Report, error) {
	select {
	case d.gate <- struct{}{}:
		defer func() { <-d.gate }()
	case <-ctx.Done():
		return nil, fmt.Errorf("segments: apply stopped while it waited for another apply of the diff: %w", ctx.Err())
	}

	if d.applied {
		return nil, ErrApplied
	}

	calls := append(slices.Clone(d.opts), func(c *callConfig) { c.dryRun = false })

	rep, err := d.writer.setHeld(ctx, d.name, segmentadmin.NewSliceSource(d.input), calls, d)
	if err == nil {
		d.applied = true
	}

	return rep, err
}

// verify refuses, before the first write, a plan that is not the diff: the same members to add and to remove. A nil
// diff accepts every plan (a plain [Writer.Set]).
func (d *Diff) verify(r *run, stale, fresh int64) error {
	if d == nil {
		return nil
	}

	if fresh != int64(len(d.adds)) || stale != int64(len(d.removes)) {
		return fmt.Errorf("%w: %d to add and %d to remove were shown, %d and %d now", ErrStale,
			len(d.adds), len(d.removes), fresh, stale)
	}

	if !inState(r.members, d.adds, stateNew) || !inState(r.members, d.removes, stateStale) {
		return fmt.Errorf("%w: the members to change are not the ones that were shown", ErrStale)
	}

	return nil
}

// inState tells whether every id is in the map, in the state.
func inState(members map[string]uint8, ids []string, want uint8) bool {
	for _, id := range ids {
		if got, ok := members[id]; !ok || got != want {
			return false
		}
	}

	return true
}
