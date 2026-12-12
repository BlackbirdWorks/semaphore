package segments

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// source gives the members of a call one at a time, and [io.EOF] at the end.
type source = segmentadmin.Source

// member states of the map that a diff builds.
const (
	stateStale uint8 = iota // in the store, not in the list: to remove
	stateKept               // in the store and in the list
	stateNew                // in the list, not in the store: to add
)

// run is the state of one call that writes.
type run struct {
	// keeper renews the lock while the call holds it: nil for a dry run.
	keeper   *segmentadmin.Keeper
	held     *Diff // the diff that [Diff.Apply] applies: refused with [ErrStale] when the plan under the lock differs
	seg      *segment
	rep      *Report
	members  map[string]uint8
	planned  map[string]struct{} // the ids of a dry run that were looked up
	writer   *Writer
	call     callConfig
	token    string
	pending  string // the pending id that the signal of this call clears
	chunk    []string
	stale    int64
	locked   bool
	lostLock bool // a write found the lock taken by another writer: the record is not this call's to fill
	unproven bool // a renewal failed with no answer about the lock: the call cannot prove that it still holds it
	unsure   bool // a call failed after it was sent: what it confirmed is not all it did
	force    bool // the call is an explicit announcement: the version key is written for a lookup segment too
	record   bool // the call records a change that was made elsewhere: it ends its own mark only
	// keyDone: the change that the call records wrote the version key itself, so the call does not write it again
	keyDone bool
	sent    bool
	diffed  bool
	// replaced: the mark of a [PendingMark] replaced a mark that another call had left: this call announces too
	replaced bool
	// inherited: the pending mark was set by an earlier call that did not finish telling the relays; this call sends it
	inherited bool
}

// count is a number of members that may be unknown.
type count struct {
	n  int64
	ok bool
}

// lease is what every mutating call of the port carries: the segment, the token of the call and the life of its lock.
func (r *run) lease() *store.Lease {
	return &store.Lease{Ref: &r.seg.ref, Token: r.token, TTL: r.writer.cfg.lockTTL}
}

// refused records a refusal of a guarded call and tells whether it was one: a lock that is not the token's is a known
// loss, after which the call writes nothing more (the pending mark that it set stays for the next writer or a bump).
func (r *run) refused(err error) bool {
	if errors.Is(err, store.ErrLockNotHeld) {
		r.lostLock = true

		return true
	}

	return false
}

func (w *Writer) begin(name string, calls []CallOption) (*run, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	r := &run{writer: w, seg: seg, rep: &Report{}, members: map[string]uint8{}, planned: map[string]struct{}{}}

	for _, opt := range calls {
		if opt != nil {
			opt(&r.call)
		}
	}

	r.rep.DryRun = r.call.dryRun

	r.token, err = newToken(tokenBytes)
	if err != nil {
		return nil, err
	}

	return r, nil
}

// Set makes the members of the segment exactly the given list: it reads what the store holds, compares, and sends
// only what differs, under the lock of the segment. The same list again writes nothing and announces nothing. The
// Report is nil only for a call that was refused before it touched the store (see [Report]).
//
// Errors (errors.Is): [ErrUnknownSegment], [ErrEmptyInput], [ErrReadOnly], [ErrWriterRunning], [ErrLockLost],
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
//
// Errors: as [Writer.Set].
func (w *Writer) Remove(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	return w.change(ctx, name, segmentadmin.NewSliceSource(members), true, opts, nil)
}

// RemoveFrom is [Writer.Remove] for an input that streams the members (see [Writer.SetFrom]).
//
// Errors: as [Writer.SetFrom].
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

// start takes the lock (not for a dry run: nothing is written) and starts the keeper that renews it while the call
// works. The context that it returns ends when the keeper finds the lock lost: the call uses it from here on.
func (r *run) start(ctx context.Context) (context.Context, error) {
	if r.call.dryRun {
		return ctx, nil
	}

	var held bool

	err := retry(ctx, func() error {
		var lockErr error

		held, lockErr = r.writer.store.Lock(ctx, &r.seg.ref, r.token, r.writer.cfg.lockTTL)
		if lockErr != nil {
			return fmt.Errorf("lock: %w", lockErr)
		}

		return nil
	})
	if err != nil {
		r.locked = true // it may have been taken: release it by token
		_ = r.unlock(ctx)

		return ctx, fmt.Errorf("take the lock: %w", err)
	}

	if !held {
		return ctx, ErrWriterRunning
	}

	r.locked = true

	keeper, kctx := segmentadmin.StartKeeper(ctx, &segmentadmin.KeeperConfig{
		LockTTL: r.writer.cfg.lockTTL,
		Renew:   r.renewHeld,
	})
	r.keeper = keeper

	return kctx, nil
}

// renewHeld is the strict renewal of the keeper ([store.Locker.Renew]): a lock that has expired is not taken again,
// even when no other writer came in between, because the members that the call has read may be stale by then.
func (r *run) renewHeld(ctx context.Context) (bool, error) {
	err := r.writer.store.Renew(ctx, &r.seg.ref, r.token, r.writer.cfg.lockTTL)
	if errors.Is(err, store.ErrLockNotHeld) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("renew the lock: %w", err)
	}

	return true, nil
}

// keepLock stops a call whose lock the keeper found lost or whose renewal got no answer ([run.unproven]): the keeper
// renews the lock by time, so a step that blocks (a slow input, a run of empty scan pages) does not lose it. A lost
// lock is [ErrLockLost]: nothing was written yet in a read phase (or the write phase finds out by its own fence).
func (r *run) keepLock(_ context.Context) error {
	if r.keeper.Unproven() {
		r.unproven = true
	}

	if r.keeper.Lost() {
		r.lostLock = true

		return ErrLockLost
	}

	return nil
}

// lockLost tells that a write or the keeper found the lock taken by another writer.
func (r *run) lockLost() bool { return r.lostLock || r.keeper.Lost() }

// lostErr turns the stop that the keeper caused (the context that it cancelled) into [ErrLockLost].
func (r *run) lostErr(err error) error {
	if !r.keeper.Lost() || errors.Is(err, ErrLockLost) {
		return err // a call that the keeper found lost never reports success: what it had to announce was skipped
	}

	r.lostLock = true

	if err == nil {
		return ErrLockLost
	}

	return fmt.Errorf("%w: %w", ErrLockLost, err)
}

// renew renews the lock now, strictly, right before a step that is not a call of the port. A lock that is not the
// token's or has ended is [ErrLockLost]. A renewal that fails with no answer about the lock (the network) leaves the
// call unable to prove that it holds the lock: it may not write what only the holder may write (see [run.writeMeta]).
func (r *run) renew(ctx context.Context) error {
	err := r.writer.store.Renew(ctx, &r.seg.ref, r.token, r.writer.cfg.lockTTL)
	if errors.Is(err, store.ErrLockNotHeld) {
		r.lostLock = true

		return ErrLockLost
	}

	if err != nil {
		r.unproven = true

		return fmt.Errorf("renew the lock: %w", err)
	}

	return nil
}

// unlock releases the lock, on a context of its own: the one of the call may be the failure.
func (r *run) unlock(ctx context.Context) error {
	if !r.locked {
		return nil
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	r.locked = false

	r.keeper.Stop() // the keeper ends before the lock is released: it does not renew a lock that is gone

	err := r.writer.store.Unlock(cctx, &r.seg.ref, r.token) // the ttl removes a lock that stays
	if err != nil {
		return fmt.Errorf("unlock: %w", err)
	}

	return nil
}

// accept normalises an id as the relay does before a lookup. An id with a control character is rejected, and so is
// one that would be a key that the writer keeps next to the members of a keys layout segment (its lock, import,
// metadata or version key): both count as invalid, and the id is never named.
func (w *Writer) accept(seg *segment, rec *segmentadmin.Record) (string, segmentadmin.Reason) {
	if rec.Reason != "" {
		return "", rec.Reason
	}

	id, ok := resolver.NormalizeID(w.cfg.normalize.resolver(), rec.ID)

	switch {
	case !ok:
		return "", segmentadmin.ReasonInvalid
	case id == "":
		return "", segmentadmin.ReasonEmpty
	case w.cfg.maxID > 0 && len(id) > w.cfg.maxID:
		return "", segmentadmin.ReasonTooLong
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

	stale, fresh := r.tally()

	err = r.checkFit(ctx, stale, fresh)
	if err != nil {
		return 0, 0, err
	}

	err = r.beforeWrite(ctx, stale+fresh)
	if err != nil {
		return 0, 0, err
	}

	r.rep.Unchanged = int64(len(r.members)) - stale - fresh
	r.stale, r.diffed = stale, true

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

	r.rep.MetaSeen = meta.Version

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

// tally counts the members to remove and to add.
func (r *run) tally() (int64, int64) {
	var stale, fresh int64

	for _, state := range r.members {
		switch state {
		case stateStale:
			stale++
		case stateNew:
			fresh++
		}
	}

	return stale, fresh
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

	if meta.Pending == "" && found && meta.HasMembers && meta.Members == r.rep.Unchanged {
		return nil // nothing to do: no write, no signal
	}

	r.pending = meta.Pending

	return r.signal(ctx)
}

// swapWanted tells whether the changed share is large enough for a whole replacement: a snapshot set only.
func (r *run) swapWanted(stale, fresh int64) bool {
	share := r.writer.cfg.swapShare

	return share > 0 && r.seg.mode == ModeSnapshot && r.seg.ref.Layout == LayoutSet &&
		float64(stale+fresh) >= share*float64(len(r.members))
}

// readStore puts every member of the store in the map, as one that the list has not named yet.
func (r *run) readStore(ctx context.Context) error {
	err := r.writer.store.Scan(ctx, &r.seg.ref, func(ids []string) error {
		for _, id := range ids {
			r.members[id] = stateStale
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
	})
	if err != nil {
		return fmt.Errorf("read the segment: %w", err)
	}

	return nil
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

// inPlace sends the removes, then the adds: a store with a size limit then never holds more than the final list
// (which [run.checkFit] approved), so a list that fits after its removes is never refused half way.
func (r *run) inPlace(ctx context.Context) error {
	err := r.send(ctx, stateStale, true)
	if err == nil {
		err = r.send(ctx, stateNew, false)
	}

	if err != nil {
		return r.partial(ctx, err)
	}

	return nil
}

// send sends the members in a state, a pipeline of batches at a time.
func (r *run) send(ctx context.Context, state uint8, remove bool) error {
	size := r.writer.cfg.batch * r.writer.cfg.pipeline
	r.chunk = r.chunk[:0]

	for id, got := range r.members {
		if got != state {
			continue
		}

		r.chunk = append(r.chunk, id)

		if len(r.chunk) < size {
			continue
		}

		err := r.apply(ctx, r.chunk, remove)
		if err != nil {
			return err
		}

		r.chunk = r.chunk[:0]
	}

	return r.apply(ctx, r.chunk, remove)
}

// apply sends ids as batches in one pipeline.
func (r *run) apply(ctx context.Context, ids []string, remove bool) error {
	if len(ids) == 0 {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("stopped: %w", err)
	}

	if r.call.dryRun {
		return r.plan(ctx, ids, remove)
	}

	err = r.markPending(ctx)
	if err != nil {
		return err
	}

	r.sent = true // from here on, a lost reply may hide a batch that was applied

	batches := slices.Collect(slices.Chunk(ids, r.writer.cfg.batch))
	for i := range batches {
		batches[i] = slices.Clone(batches[i]) // the pipeline of the adapter must not see the chunk change
	}

	changed, held, err := r.writer.store.Apply(ctx, &r.seg.ref, &store.Change{
		Token: r.token, Batches: batches, TTL: r.writer.cfg.lockTTL, Remove: remove,
	})
	r.rep.Writes += int64(len(batches))

	if remove {
		r.rep.Removed += changed
	} else {
		r.rep.Added += changed
	}

	if err != nil {
		if !r.refused(err) && !errors.Is(err, store.ErrRefused) {
			r.unproven = true // no answer about the write: the call cannot prove what it did
		}

		return fmt.Errorf("write a batch: %w", err)
	}

	if !held {
		r.lostLock = true

		return ErrLockLost
	}

	return nil
}

// plan is the apply of a dry run: it asks the store which of the ids are members, in one round trip (a read: no lock,
// no write), and counts what the call would add or remove. An id counts once, however often the list names it.
func (r *run) plan(ctx context.Context, ids []string, remove bool) error {
	fresh := make([]string, 0, len(ids))

	for _, id := range ids {
		if _, again := r.planned[id]; !again {
			r.planned[id] = struct{}{}
			fresh = append(fresh, id)
		}
	}

	if len(fresh) == 0 {
		return nil
	}

	found, err := r.writer.store.Contains(ctx, &r.seg.ref, fresh)
	if err != nil {
		return fmt.Errorf("look up: %w", err)
	}

	if len(found) != len(fresh) {
		return fmt.Errorf("%w: the store answered %d of %d ids", ErrBadReply, len(found), len(fresh))
	}

	for _, member := range found {
		switch {
		case remove && member:
			r.rep.Removed++
		case !remove && !member:
			r.rep.Added++
		}
	}

	return nil
}

// swap replaces the set with the ids of the map in one step.
func (r *run) swap(ctx context.Context, stale, fresh int64) error {
	ids := func(yield func(string) bool) {
		for id, state := range r.members {
			if state != stateStale && !yield(id) {
				return
			}
		}
	}

	err := r.markPending(ctx)
	if err != nil {
		return err
	}

	// Replace needs a live lock of the token and takes none itself: the store decides, before anything is staged.
	writes, err := r.writer.store.Replace(ctx, &r.seg.ref, &store.Replacement{
		IDs: ids, Token: r.token, BatchSize: r.writer.cfg.batch, TTL: r.writer.cfg.lockTTL,
		AllowEmpty: r.call.allowEmpty,
	})
	r.rep.Writes = writes

	if errors.Is(err, store.ErrMaybeChanged) {
		r.sent = true // the swap may have happened: the relays are told as for a partial change
		r.unproven = true

		return r.partial(ctx, fmt.Errorf("replace the members: %w", err))
	}

	// the lock was taken over: nothing was swapped
	if errors.Is(err, store.ErrLockNotHeld) || errors.Is(err, segmentadmin.ErrLockLost) {
		r.lostLock = true

		return fmt.Errorf("replace the members: %w: %w", ErrLockLost, err)
	}

	if errors.Is(err, store.ErrRefused) && !r.inherited {
		r.dropPending(ctx) // the store refused the swap before it wrote anything: nothing to announce
	}

	if err != nil {
		return fmt.Errorf("replace the members: %w", err)
	}

	r.rep.Swapped = true
	r.rep.Added, r.rep.Removed = fresh, stale

	return nil
}

// partial is the end of a call that stopped after a batch was sent: the relays are told and the metadata is written
// with the counts of the store, on a context of its own.
func (r *run) partial(ctx context.Context, err error) error {
	if !r.sent {
		return err
	}

	if errors.Is(err, store.ErrRefused) && r.rep.Added+r.rep.Removed == 0 && !r.inherited {
		r.dropPending(ctx) // the store refused the call before it wrote anything: nothing to announce

		return err
	}

	// the first batch met a lock that is not the call's: it wrote nothing, so the call is not partial
	if errors.Is(err, ErrLockLost) && r.lockLost() && !r.unproven && r.rep.Added+r.rep.Removed == 0 && !r.inherited {
		return err
	}

	r.unsure = true // a reply may have been lost: the confirmed counts are not the members in the store

	signalErr := r.signal(ctx) // nothing after a known loss of the lock

	return fmt.Errorf("%w: %d added and %d removed were confirmed: %w",
		ErrPartial, r.rep.Added, r.rep.Removed, errors.Join(err, signalErr))
}

// complete announces a change that was applied and records it.
func (r *run) complete(ctx context.Context) error {
	if r.call.dryRun {
		return nil
	}

	if r.rep.Added+r.rep.Removed == 0 && !r.inherited {
		r.dropPending(ctx) // nothing changed: the relay has nothing to learn

		return nil
	}

	return r.signal(ctx)
}

// markPending records in the store, before the first write of the call, that a change is under way and not yet
// announced. A writer that dies after its writes leaves the mark, and the next call of any writer signals.
func (r *run) markPending(ctx context.Context) error {
	if r.pending != "" || r.call.dryRun {
		return nil
	}

	// An earlier mark is only noted (the call then announces even when it changes nothing): the call writes members, so
	// it sets a mark of its own. Another writer that ends the earlier id (a swap that released the lock before it
	// recorded) then cannot clear the mark of a change that this call has not announced.
	err := r.inheritMark(ctx)
	if err != nil {
		return err
	}

	id, err := newToken(versionBytes)
	if err != nil {
		return err
	}

	replaced, err := r.writer.setPending(ctx, r.lease(), r.seg.metaKey, id)
	if r.refused(err) { // the first write of the call is refused by the store: nothing at all was changed
		return fmt.Errorf("%w: %w: %w", ErrLockLost, ErrNotMarked, r.seg.markFailure(err))
	}

	if err != nil {
		return fmt.Errorf("%w: mark the change pending: %w", ErrNotMarked, r.seg.markFailure(err))
	}

	// the store reports what the write replaced, in the same step: a mark that came after the read above is noted too
	r.inherited = r.inherited || replaced
	r.pending = id

	return nil
}

// inheritMark notes the pending mark that an earlier call left, when there is one: the call holds the lock, so no
// writer that still works owns a mark that is there. The call announces it, even when it changes nothing, and a call
// that writes members replaces it with an id of its own (see [run.markPending]).
func (r *run) inheritMark(ctx context.Context) error {
	meta, _, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if err != nil {
		return r.seg.unreadable("read the pending mark", err)
	}

	if meta.Pending == "" {
		return nil
	}

	r.pending, r.inherited = meta.Pending, true

	return nil
}

// dropPending removes the mark of a call that wrote nothing new. A failure leaves it: the next call signals once more,
// which is harmless.
func (r *run) dropPending(ctx context.Context) {
	if r.pending == "" {
		return
	}

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	if r.lockLost() {
		return // the lock is not ours: the mark stays for the next writer
	}

	_ = r.writer.store.ClearPending(fctx, r.lease(), r.seg.metaKey, r.pending)
}

// seePending reads the pending mark that a signal that began no change of its own ends: the mark that it clears is the
// one that it saw, so a newer one that a change sets meanwhile stays. A read that fails is an error and nothing is
// written: it does not say that there is no mark, and a signal that went on would leave an older mark behind. A record
// that cannot be decoded ([ErrBadMeta]) is the exception: the store answered, the record is what the signal rewrites,
// and no mark can be read from it, so none is cleared (a mark stays for the next call to announce).
func (r *run) seePending(ctx context.Context) error {
	if r.pending != "" {
		return nil
	}

	meta, _, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if errors.Is(err, ErrBadMeta) {
		return nil
	}

	if err != nil {
		return r.seg.unreadable("read the pending mark", err)
	}

	r.pending = meta.Pending

	return nil
}

// settleRecord decides what a record ends. The mark of the call is cleared when it is still the one in the store. A
// mark that is not the call's own (a change of another writer that was not announced) makes the call announce, and is
// the one that it clears, by the id that it read: the announcement covers that change too. A mark that the call's
// own mark replaced was set before the change that is recorded, so the one signal of that change covers it: with
// [WithKeyWritten] the key is not written again.
//
// It returns true when there is nothing to record: the mark of the call is gone and no other is there. A read that
// fails is an error and nothing is written: it does not say that the mark is gone, and a write on that guess would
// count the metadata up and announce a second time.
func (r *run) settleRecord(ctx context.Context) (bool, error) {
	own := r.pending

	meta, _, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if err != nil {
		return false, r.seg.unreadable("read the pending mark", err)
	}

	switch {
	case meta.Pending == "":
		return true, nil
	case meta.Pending != own:
		r.rep.Adopted = true
		r.pending = meta.Pending
		r.record, r.keyDone = false, false
	case r.replaced:
		// the older mark was set before the caller's own write, so that write (and its version key) covers that change
		// too: only a mark that came after [Writer.MarkPending] may postdate the key
		r.record = false
	}

	return false, nil
}

// signal tells the relays (the version key of a snapshot segment) and records the change in the metadata, on a context
// of its own. The metadata write clears the pending mark (when it is still the one of this call) only when the version
// key was written: otherwise the mark stays in the store for the next call, of any writer, to find.
func (r *run) signal(ctx context.Context) error {
	if r.lockLost() {
		return nil // a known loss: the call changes nothing more, the new holder signals
	}

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	if r.record {
		done, err := r.settleRecord(fctx)
		if err != nil || done {
			return err
		}
	} else {
		err := r.seePending(fctx)
		if err != nil {
			return err
		}
	}

	announceErr := r.announce(fctx)
	if r.refused(announceErr) {
		return fmt.Errorf("%w: %w", ErrLockLost, announceErr) // nothing more: not the record, not the mark
	}

	ends := r.pending
	if announceErr != nil || r.unproven { // a call that cannot prove its lock does not end a mark as its owner
		ends = ""
	}

	metaErr := r.writeMeta(fctx, ends)
	if r.refused(metaErr) {
		return fmt.Errorf("%w: %w", ErrLockLost, errors.Join(announceErr, metaErr))
	}

	return errors.Join(announceErr, metaErr)
}

// announce writes a new value to the version key of a snapshot segment. The value is the time, a dot and 16 random
// hex characters, so that two writes never leave the same value: a relay that compares it always sees a change.
func (r *run) announce(ctx context.Context) error {
	if r.keyDone || r.seg.versionKey == "" || r.seg.mode != ModeSnapshot && !r.force {
		return nil
	}

	suffix, err := newToken(versionBytes)
	if err != nil {
		return err
	}

	version := stamp() + "." + suffix

	send := func() error { return r.writer.store.Announce(ctx, r.lease(), r.seg.versionKey, version) }
	if r.unproven {
		err = send() // one attempt: a call that cannot prove its lock does not keep sending
	} else {
		err = retry(ctx, send)
	}

	if err != nil {
		return fmt.Errorf("%w: %w", ErrNotAnnounced, err)
	}

	r.rep.Announced = version

	return nil
}

// known is the number of members that the call established: after a diff it is what the store held, less what was
// removed, plus what was added; a call that did not read the store knows none.
func (r *run) known() count {
	if !r.diffed {
		return count{}
	}

	return count{n: r.rep.Unchanged + r.stale - r.rep.Removed + r.rep.Added, ok: true}
}

// memberCount is the number of members after the call for the metadata: a keys layout segment is known from the diff
// of a call that went through, or else counted up to a limit and left unknown above it (and after a call whose replies
// were lost). A set is counted by the store in the step that writes the metadata when it can (see [Writer.writeMeta]).
func (r *run) memberCount(ctx context.Context) (count, error) {
	if r.seg.ref.Layout == LayoutKeys && r.diffed {
		if r.unsure {
			return count{}, nil // the confirmed changes may be less than the real ones: no count is better than a wrong one
		}

		return r.known(), nil
	}

	n, more, err := r.writer.store.Count(ctx, &r.seg.ref, statLimit)
	if err != nil {
		return count{}, fmt.Errorf("count the members: %w", err)
	}

	return count{n: n, ok: !more}, nil
}

// countAtWrite tells whether the store can count the members of the segment in the step that writes the metadata: a set
// whose key is in the slot of the metadata key. Then the count is true at the moment of the write, whichever writer
// wrote last. Other segments are counted by a command before the write.
func (r *run) countAtWrite() bool {
	return r.seg.ref.Layout == LayoutSet && segmentadmin.Slot(r.seg.ref.Key) == segmentadmin.Slot(r.seg.metaKey)
}

func (r *run) writeMeta(ctx context.Context, clearPending string) error {
	write := &store.MetaWrite{
		UpdatedAt: clock.Now().UTC(), Layout: r.seg.ref.Layout, Mode: r.seg.mode, ClearPending: clearPending,
		VersionOnly: r.unproven,
	}

	switch {
	case r.unproven: // a call that cannot prove its lock leaves the layout, mode and count of the holder alone
	case r.countAtWrite():
		write.CountSet = &r.seg.ref
	default:
		members, err := r.memberCount(ctx)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrMetaNotWritten, err)
		}

		write.Members, write.HasMembers = members.n, members.ok
	}

	version, err := r.writer.store.WriteMeta(ctx, r.lease(), r.seg.metaKey, write)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMetaNotWritten, err)
	}

	r.rep.MetaWritten = version

	return nil
}

// nextRecord reads one record of a streaming call: it stops for a context that ended and renews the lock first, because
// the source may be slow and the lock lives a minute. The end of the input is [io.EOF], unwrapped.
func (r *run) nextRecord(ctx context.Context, src source) (segmentadmin.Record, error) {
	err := ctx.Err()
	if err != nil {
		return segmentadmin.Record{}, fmt.Errorf("stopped: %w", err)
	}

	err = r.keepLock(ctx)
	if err != nil {
		return segmentadmin.Record{}, err
	}

	rec, err := src.Next()
	if errors.Is(err, io.EOF) {
		return rec, io.EOF
	}

	if err != nil {
		return rec, fmt.Errorf("read the input: %w", err)
	}

	return rec, nil
}

// applyAll reads the list and applies it in batches, without reading the store.
func (r *run) applyAll(ctx context.Context, src source, remove bool) error {
	size := r.writer.cfg.batch * r.writer.cfg.pipeline

	flush := func() error {
		err := r.apply(ctx, r.chunk, remove)
		r.chunk = r.chunk[:0]

		return err
	}

	for {
		rec, err := r.nextRecord(ctx, src)
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return r.partial(ctx, err)
		}

		r.rep.Read++

		id, reason := r.writer.accept(r.seg, &rec)
		if reason != "" {
			r.rep.Rejected.add(reason)

			continue
		}

		r.rep.Accepted++
		r.chunk = append(r.chunk, id)

		if len(r.chunk) >= size {
			err = flush()
			if err != nil {
				return r.partial(ctx, err)
			}
		}
	}

	err := flush()
	if err != nil {
		return r.partial(ctx, err)
	}

	if r.pending == "" && !r.call.dryRun {
		err = r.inheritMark(ctx) // no id was sent: a mark that an earlier call left is still announced
		if err != nil {
			return err
		}
	}

	r.rep.Unchanged = r.rep.Accepted - r.rep.Added - r.rep.Removed

	return r.complete(ctx)
}

// Bump announces the segment again without a change of members: it writes a new value to the version key, when the
// definition has one, and counts the metadata up. It is an explicit action: a lookup segment that declares a version
// key gets the key too (a relay that watches it drops its cached answers), although a change through [Writer.Add],
// [Writer.Remove] or [Writer.Set] never writes that key of a lookup segment. Use it after a call returned
// [ErrNotAnnounced], or [ErrMetaNotWritten] for a change that was applied when the list is no longer at hand; a call
// that could not write its metadata is best repeated with the same list, which also takes over its pending mark.
//
// A pending mark is a change that was begun and not yet announced, and the writer that set it may still be running.
// Bump takes the lock of the segment like every other write: when another writer holds it, Bump writes nothing and
// returns [ErrWriterRunning], so it never clears or races the mark of a writer that may still run.
//
// Errors: [ErrUnknownSegment], [ErrReadOnly], [ErrWriterRunning], [ErrLockLost], [ErrStore], [ErrNotAnnounced],
// [ErrMetaNotWritten], [ErrMetaUnreadable], [ErrMetaKeyType].
func (w *Writer) Bump(ctx context.Context, name string) (*Report, error) {
	return w.announceOnly(ctx, name, func(r *run) { r.force = true })
}

// PendingMark is the pending mark that [Writer.MarkPending] set: the id of one change that is not yet announced.
// The zero value is no mark and is refused by [Writer.Record] and [Writer.Unmark]. Only the call that holds it ends it.
type PendingMark struct {
	id       string
	replaced bool
}

// RecordOption changes one call of [Writer.Record].
type RecordOption func(*run)

// WithKeyWritten tells [Writer.Record] that the change itself wrote the version key (the atomic swap of the CLI import
// does), so that Record does not write it a second time: one change, one signal.
func WithKeyWritten() RecordOption { return func(r *run) { r.keyDone = true } }

// Record writes the metadata of a segment whose members were changed by code that does not go through the writer (a
// swap import of the CLI, your own bulk load): the version counts up, the member count is the true one and the mark is
// cleared. The mark is the one that [Writer.MarkPending] returned for this change: only that id is cleared, by
// comparison. Record sends the one signal that [Writer.Set] sends: it writes the version key of a snapshot segment that
// declares one (a lookup segment never gets an automatic key write, [Writer.Bump] writes it), and the metadata
// version is the signal of every segment. Pass [WithKeyWritten] when the change wrote the version key itself. When
// the store holds a mark that came after [Writer.MarkPending] (another writer's change that was not announced), Record
// always announces, so that one signal covers every change that is not told yet, and ends that other mark by the id
// that it read. A mark that [Writer.MarkPending] replaced was set before the change, so the signal of the change
// covers it. A mark that another writer sets later is never cleared. A read of the metadata that fails is an error and
// nothing is written. The lock rules are those of [Writer.Bump].
//
// The zero mark is refused with [ErrNoPendingMark]. A mark that is no longer in the store, with no other mark there,
// has been ended already (by a record or a bump of this change, or by another writer that announced it): Record then
// writes nothing and returns nil, so calling it twice with one mark counts the metadata up once.
func (w *Writer) Record(
	ctx context.Context, name string, mark PendingMark, opts ...RecordOption,
) (*Report, error) {
	if mark.id == "" {
		return nil, ErrNoPendingMark
	}

	return w.announceOnly(ctx, name, func(r *run) {
		for _, opt := range opts {
			if opt != nil {
				opt(r)
			}
		}

		r.record = true
		r.pending, r.replaced = mark.id, mark.replaced
	})
}

// MarkPending sets a pending mark of its own on a segment whose members are about to be changed by code that does not
// go through the writer (a swap import of the CLI), and returns it. Pass it to [Writer.Record] once the change is
// made: when the record then fails, the mark is what lets a repeat of the call, or a bump, repair the metadata. A
// mark that was there (an earlier change that was not announced) is replaced, and the returned mark remembers that,
// so that [Writer.Record] announces for both. It takes no lock: the lock belongs to the call that changes members, and
// token is the token that the caller holds it with; the store sets the mark only while that token holds a live lock.
// When it fails nothing is written and the error wraps [ErrNotMarked] (and [ErrLockLost] for a lock that is not the
// token's).
func (w *Writer) MarkPending(ctx context.Context, name, token string) (PendingMark, error) {
	r, err := w.begin(name, nil)
	if err != nil {
		return PendingMark{}, err
	}

	if token == "" {
		return PendingMark{}, fmt.Errorf("%w: a pending mark needs the token of the caller's lock", ErrBadOptions)
	}

	r.token = token // the lock of the caller: the store checks it in the step that writes the mark

	id, err := newToken(versionBytes)
	if err != nil {
		return PendingMark{}, err
	}

	replaced, err := w.setPending(ctx, r.lease(), r.seg.metaKey, id)
	if r.refused(err) {
		return PendingMark{}, fmt.Errorf("%w: %w: %w", ErrLockLost, ErrNotMarked, r.seg.markFailure(err))
	}

	if err != nil {
		return PendingMark{}, fmt.Errorf("%w: %w", ErrNotMarked, r.seg.markFailure(err))
	}

	return PendingMark{id: id, replaced: replaced}, nil
}

// setPending sets the mark and tells whether it replaced another one. The store returns the replaced id in the step
// that writes, so no mark can fall between a read and the write. A write that was sent again after a lost reply may
// have replaced a mark that its first send did not report: that counts as a replacement (one spare signal at most).
func (w *Writer) setPending(ctx context.Context, lease *store.Lease, key, id string) (bool, error) {
	var (
		previous string
		sends    int
	)

	err := retry(ctx, func() error {
		sends++

		var setErr error

		previous, setErr = w.store.SetPending(ctx, lease, key, id)
		if setErr != nil {
			return fmt.Errorf("set pending: %w", setErr)
		}

		return nil
	})
	if err != nil {
		return false, err
	}

	return previous != "" && previous != id || previous == id && sends > 1, nil
}

// Unmark removes the mark of a change that provably did not happen. It clears the id of the mark by comparison, so a
// mark of another writer stays, and it does nothing for a mark that replaced another one (that change may not be
// announced: the next call announces, which costs one spare signal and never loses one).
func (w *Writer) Unmark(ctx context.Context, name string, mark PendingMark) error {
	r, err := w.begin(name, nil)
	if err != nil {
		return err
	}

	if mark.id == "" {
		return ErrNoPendingMark
	}

	if mark.replaced {
		return nil
	}

	ctx, err = r.start(ctx)
	if err != nil {
		return fmt.Errorf("%w: take the lock: %w", ErrMetaNotWritten, err)
	}

	defer func() { _ = r.unlock(ctx) }()

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	err = w.store.ClearPending(fctx, r.lease(), r.seg.metaKey, mark.id)
	if err != nil {
		return fmt.Errorf("%w: clear the pending mark: %w", ErrMetaNotWritten, err)
	}

	return nil
}

func (w *Writer) announceOnly(ctx context.Context, name string, mode func(*run)) (*Report, error) {
	r, err := w.begin(name, nil)
	if err != nil {
		return nil, err
	}

	mode(r)

	ctx, err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	defer func() { _ = r.unlock(ctx) }()

	return r.rep, r.signal(ctx)
}
