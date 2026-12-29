package segments

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"unicode"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// accept normalises an id as the relay does before a lookup. An id with a control character is rejected, and so is
// one that would be a key that the writer keeps next to the members of a keys layout segment (its lock, import,
// metadata or version key): both count as invalid, and the id is never named.
func (w *Writer) accept(seg *segment, rec *segmentadmin.Record) (string, segmentadmin.Reason) {
	if rec.Reason != "" {
		return "", rec.Reason
	}

	id, ok, tooLong := resolver.KeyWithin(w.cfg.normalize.resolver(), rec.ID, w.cfg.maxID)

	switch {
	case !ok:
		return "", segmentadmin.ReasonInvalid
	case tooLong:
		return "", segmentadmin.ReasonTooLong
	case id == "":
		return "", segmentadmin.ReasonEmpty
	case strings.ContainsFunc(id, unicode.IsControl), seg.reservedMember(id):
		return "", segmentadmin.ReasonInvalid
	}

	return id, ""
}

// execute is the whole of a call that changes a segment: [run.compare] reads the store and the input and counts what
// differs, [run.write] does what the call is for (nothing for a dry run).
func (r *run) execute(ctx context.Context, src source) error {
	stale, fresh, err := r.compare(ctx, src)
	if err != nil {
		return err
	}

	return r.write(ctx, stale, fresh)
}

// compare reads the store and the input and tells how many members are stale (to remove) and fresh (to add). A
// held diff is checked here, before anything is written.
func (r *run) compare(ctx context.Context, src source) (int64, int64, error) {
	err := r.observe(ctx)
	if err != nil {
		return 0, 0, err
	}

	err = r.readStore(ctx)
	if err != nil {
		return 0, 0, err
	}

	err = r.readInput(ctx, src)
	if err != nil {
		return 0, 0, err
	}

	if r.rep.Accepted == 0 && !r.call.allowEmpty {
		return 0, 0, ErrEmptyInput
	}

	stale, fresh, protected := r.tally()

	err = r.checkFit(ctx, stale, fresh)
	if err != nil {
		return 0, 0, err
	}

	err = r.beforeWrite(ctx, stale+fresh)
	if err != nil {
		return 0, 0, err
	}

	r.rep.Kept.TooLong = protected
	r.rep.Unchanged = int64(len(r.members)) - stale - fresh - protected
	r.stale, r.out.diffed = stale, true

	return stale, fresh, nil
}

// write does what the call is for once [run.compare] has counted: nothing for a dry run, a signal that was lost
// earlier for a call with nothing to change, else the swap or the in-place write and the announcement.
func (r *run) write(ctx context.Context, stale, fresh int64) error {
	var err error

	switch {
	case r.call.dryRun:
		r.rep.Added, r.rep.Removed = fresh, stale

		return nil
	case stale+fresh == 0:
		return r.reconcile(ctx) // nothing to write; a signal that was lost earlier is sent now
	case r.swapWanted(stale, fresh):
		err = r.swap(ctx, stale, fresh)
	default:
		err = r.inPlace(ctx)
	}

	if err != nil {
		return err
	}

	return r.complete(ctx)
}

// observe reads the version of the metadata under the lock, before the first read of the store, and keeps it in the
// report: the state that this call looked at. A call that writes nothing has no version of its own, and the caller
// that records something about what it saw needs one. A dry run holds no lock and writes nothing: it observes nothing.
func (r *run) observe(ctx context.Context) error {
	if r.call.dryRun {
		return nil
	}

	meta, _, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if err != nil {
		return r.seg.unreadable("look at the version", err)
	}

	r.rep.MetaSeen, r.rep.MetaEpoch = meta.Version, meta.Epoch

	return nil
}

// beforeWrite runs the step of the caller, if any: after the whole input was read, before the first write, and only
// when the call has a member to write (an input equal to the members changes nothing that the step would guard).
func (r *run) beforeWrite(ctx context.Context, changes int64) error {
	if r.call.beforeWrite == nil || r.call.dryRun || changes == 0 {
		return nil
	}

	// the step of the caller is a mutation that is not a call of the port (the CLI forgets its fingerprint): the lock is
	// renewed strictly right before it, so that a writer that lost the lock never runs it
	err := r.renew(ctx)
	if err != nil {
		return err
	}

	err = r.call.beforeWrite(ctx)
	if err != nil {
		return fmt.Errorf("before the first write: %w", err)
	}

	return r.keepLock(ctx) // the step of the caller may have taken long
}

// checkFit asks the store, once and before the first write, whether the final list of members fits: the members of the
// store less the removes, plus the adds. A refusal writes nothing and raises no signal. A store without a limit
// accepts every plan. A call that applies a held [Diff] first checks that the plan is the diff ([ErrStale]).
func (r *run) checkFit(ctx context.Context, stale, fresh int64) error {
	err := r.held.verify(r, stale, fresh) // a diff that is applied must still be the plan, before anything else
	if err != nil {
		return err
	}

	if r.call.dryRun || stale+fresh == 0 {
		return nil
	}

	pick := func(state uint8) iter.Seq[string] {
		return func(yield func(string) bool) {
			for id, got := range r.members {
				if got == state && !yield(id) {
					return
				}
			}
		}
	}

	err = r.writer.store.Check(ctx, &r.seg.ref, pick(stateNew), pick(stateStale))
	if err != nil {
		return fmt.Errorf("check the members: %w", err)
	}

	return nil
}

// tally counts the members to remove, to add, and kept untouched because they exceed maxID.
func (r *run) tally() (int64, int64, int64) {
	var stale, fresh, protected int64

	for _, state := range r.members {
		switch state {
		case stateStale:
			stale++
		case stateNew:
			fresh++
		case stateProtected:
			protected++
		}
	}

	return stale, fresh, protected
}

// reconcile is the end of a call that found nothing to change. When an earlier call (of this writer or of one that
// died) began a change and did not finish telling the relays (the pending mark of the metadata is set), or the
// metadata does not say what the store holds (no record, another count: a swap whose reply was lost), it signals now,
// so a change that happened is never left unannounced.
func (r *run) reconcile(ctx context.Context) error {
	meta, found, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if err != nil {
		return r.seg.unreadable("check the record", err)
	}

	if meta.Pending == "" && found && meta.HasMembers && meta.Members == r.rep.Unchanged+r.rep.Kept.TooLong {
		return nil // nothing to do: no write, no signal
	}

	r.pend.pending = meta.Pending

	return r.signal(ctx)
}

// swapWanted tells whether the changed share is large enough for a whole replacement: a snapshot set only.
func (r *run) swapWanted(stale, fresh int64) bool {
	share := r.writer.cfg.swapShare

	return share > 0 && r.seg.mode == ModeSnapshot && r.seg.ref.Layout == LayoutSet &&
		float64(stale+fresh) >= share*float64(len(r.members))
}

// readStore puts every member of the store in the map, as stale unless longer than this writer's maxID limit. A scan
// that was interrupted starts again with an empty map: a part of the members never becomes a plan.
func (r *run) readStore(ctx context.Context) error {
	err := segmentadmin.ReadScan(ctx, func() error {
		clear(r.members)

		return r.writer.store.Scan(ctx, &r.seg.ref, r.storePage(ctx))
	})
	if err != nil {
		return fmt.Errorf("read the segment: %w", err)
	}

	return nil
}

// storePage takes one page of the members of the store.
func (r *run) storePage(ctx context.Context) func(ids []string) error {
	return func(ids []string) error {
		for _, id := range ids {
			if r.writer.cfg.maxID > 0 && len(id) > r.writer.cfg.maxID {
				r.members[id] = stateProtected
			} else {
				r.members[id] = stateStale
			}
		}

		err := r.keepLock(ctx)
		if err != nil {
			return err
		}

		err = ctx.Err()
		if err != nil {
			return fmt.Errorf("stopped: %w", err)
		}

		return nil
	}
}

// readInput marks the members that the list names.
func (r *run) readInput(ctx context.Context, src source) error {
	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("stopped: %w", err)
		}

		err = r.keepLock(ctx)
		if err != nil {
			return err
		}

		rec, err := src.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return fmt.Errorf("read the input: %w", err)
		}

		r.rep.Read++

		id, reason := r.writer.accept(r.seg, &rec)
		if reason != "" {
			r.rep.Rejected.add(reason)

			continue
		}

		r.rep.Accepted++

		switch state, found := r.members[id]; {
		case !found:
			r.members[id] = stateNew
		case state == stateStale:
			r.members[id] = stateKept
		default:
			r.rep.Duplicates++
		}
	}
}
