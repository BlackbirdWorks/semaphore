package segments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	msgCountAbandoned = "stopped waiting for the count of the members of a segment: its member count stays unknown"
	msgCountSkipped   = "skipped the count of the members of a segment: an earlier count has not returned"
)

// partial is the end of a call that stopped after a batch was sent: the relays are told and the metadata is written
// with the counts of the store, on a context of its own.
func (r *run) partial(ctx context.Context, err error) error {
	if !r.out.sent {
		return err
	}

	if errors.Is(err, store.ErrRefused) && r.rep.Added+r.rep.Removed == 0 && !r.pend.inherited {
		r.dropPending(ctx) // the store refused the call before it wrote anything: nothing to announce

		return err
	}

	// the first batch met a lock that is not the call's: it wrote nothing, so the call is not partial
	if errors.Is(err, ErrLockLost) && r.lockLost() && !r.hold.unproven && r.rep.Added+r.rep.Removed == 0 &&
		!r.pend.inherited {
		return err
	}

	r.out.unsure = true // a reply may have been lost: the confirmed counts are not the members in the store

	signalErr := r.signal(ctx) // nothing after a known loss of the lock

	return fmt.Errorf("%w: %d added and %d removed were confirmed: %w",
		ErrPartial, r.rep.Added, r.rep.Removed, errors.Join(err, signalErr))
}

// complete announces a change that was applied and records it.
func (r *run) complete(ctx context.Context) error {
	if r.call.dryRun {
		return nil
	}

	if r.rep.Added+r.rep.Removed == 0 && !r.pend.inherited {
		r.dropPending(ctx) // nothing changed: the relay has nothing to learn

		return nil
	}

	return r.signal(ctx)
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

	if r.kind.record {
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

	ends := r.pend.pending
	if announceErr != nil || r.hold.unproven { // a call that cannot prove its lock does not end a mark as its owner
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
	if r.kind.keyDone || r.seg.versionKey == "" || r.seg.mode != ModeSnapshot && !r.kind.force {
		return nil
	}

	suffix, err := newToken(versionBytes)
	if err != nil {
		return err
	}

	version := stamp() + "." + suffix

	send := func() error { return r.writer.store.Announce(ctx, r.lease(), r.seg.versionKey, version) }
	if r.hold.unproven {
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
	if !r.out.diffed {
		return count{}
	}

	return count{n: r.rep.Unchanged + r.rep.Kept.TooLong + r.stale - r.rep.Removed + r.rep.Added, ok: true}
}

// memberCount is the number of members after the call for the metadata: a keys layout segment is known from the diff
// of a call that went through, or else counted up to a limit and left unknown above it (and after a call whose replies
// were lost). A count that cannot be made is unknown too: the change is written, and its record must not depend on a
// whole read of the keys (a slot of a cluster that migrates, a user that may not run CLUSTER NODES). A store that is
// down fails the metadata write that follows. A set is counted by the store in the step that writes the metadata when
// it can (see [Writer.writeMeta]).
func (r *run) memberCount(ctx context.Context) count {
	if r.seg.ref.Layout == LayoutKeys && r.out.diffed {
		if r.out.unsure {
			return count{} // the confirmed changes may be less than the real ones: no count is better than a wrong one
		}

		return r.known()
	}

	return r.writer.boundedCount(ctx, r.seg.ref)
}

// boundedCount counts the members within [Writer.countContext], and does not wait for a store that ignores the context
// (a go-redis client without ContextTimeoutEnabled blocked on a socket): the count is then unknown, and the count that
// is left behind ends when the store returns. Until it does, no other count of the segment starts, so at most one of
// each segment is ever left behind. A warning tells that the writer stopped waiting, and one more, only once for a
// count that is left behind, that a later count was skipped.
func (w *Writer) boundedCount(ctx context.Context, ref store.Ref) count {
	// the value tells whether a skipped count was already logged for the count that runs
	skipLogged, running := w.counting.LoadOrStore(ref.Name, new(atomic.Bool))
	if running {
		if logged, ok := skipLogged.(*atomic.Bool); ok && logged.CompareAndSwap(false, true) {
			logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgCountSkipped, w.countAttrs(ref.Name)...)
		}

		return count{}
	}

	cctx, cancel := w.countContext(ctx)
	defer cancel()

	done := make(chan count, 1)

	go func() {
		var counted count

		//nolint:errcheck // a panic is logged by the guard, and leaves the count unknown
		_ = panicguard.Call(cctx, "count of the members of a segment", func() {
			n, more, err := w.store.Count(cctx, &ref, statLimit)
			counted = count{n: n, ok: err == nil && !more}
		})

		w.counting.Delete(ref.Name)

		done <- counted
	}()

	select {
	case counted := <-done:
		return counted
	case <-cctx.Done():
	}

	select {
	case counted := <-done: // it returned as the bound ran out: nothing was left behind
		return counted
	default:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgCountAbandoned, w.countAttrs(ref.Name)...)

		return count{}
	}
}

// countAttrs are the attributes of the warnings of [Writer.boundedCount]: they name no member and no value.
func (w *Writer) countAttrs(name string) []slog.Attr {
	return []slog.Attr{slog.String("segment", name), slog.Duration("bound", w.cfg.countBound)}
}

// countContext bounds the count of the members inside the budget of ctx (see [WithCountBudget]): a slow count, which
// then stays unknown, leaves the metadata write its time.
func (w *Writer) countContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, _ := ctx.Deadline() // every metadata write is on a context of [finishTimeout]

	reserved, stop := context.WithDeadline(ctx, deadline.Add(-w.cfg.countReserve))
	cctx, cancel := context.WithTimeout(reserved, w.cfg.countBound)

	return cctx, func() {
		cancel()
		stop()
	}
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
		VersionOnly: r.hold.unproven,
		Format:      redisproto.MetaFormat,
	}
	if !r.kind.force {
		write.Normalize = string(r.writer.cfg.normalize.effective())
		write.MaxIDBytes = r.writer.cfg.maxID
		write.Writer = r.writer.cfg.writer
	}

	switch {
	case r.hold.unproven: // a call that cannot prove its lock leaves the layout, mode and count of the holder alone
	case r.countAtWrite():
		write.CountSet = &r.seg.ref
	default:
		members := r.memberCount(ctx)
		write.Members, write.HasMembers = members.n, members.ok
	}

	epoch, err := newToken(epochBytes) // the one place that makes an epoch; the store keeps the first one it is given
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMetaNotWritten, err)
	}

	write.Epoch = epoch

	version, err := r.writer.store.WriteMeta(ctx, r.lease(), r.seg.metaKey, write)
	if err != nil {
		if errors.Is(err, store.ErrUnsupportedFormat) {
			return fmt.Errorf("segment %s: %w", r.seg.ref.Name, err)
		}

		return fmt.Errorf("%w: %w", ErrMetaNotWritten, err)
	}

	r.rep.MetaWritten = version
	r.rep.MetaEpoch = "" // the one that was seen is of the record before this write

	// The guard is the equality of the version under the lock. What stays open: a record that is deleted and made again
	// with the same version number between the two calls, which needs the lock lost in that moment too.
	// The lock is held: no other writer's write falls between the two. A record that cannot be read leaves the epoch
	// empty, and the caller records nothing for it.
	written, found, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if err == nil && found && written.Version == version {
		r.rep.MetaEpoch = written.Epoch
	}

	return nil
}

// Bump announces the segment again without a change of members: it writes a new value to the version key, when the
// definition has one, and counts the metadata up. Existing normalize, maxIdBytes and writer hints are left untouched.
// It is an explicit action: a lookup segment that declares a version key gets the key too (a relay that watches it
// drops its cached answers), although a change through [Writer.Add], [Writer.Remove] or [Writer.Set] never writes that
// key of a lookup segment. Use it after a call returned [ErrNotAnnounced], or [ErrMetaNotWritten] for a change that
// was applied when the list is no longer at hand; a call that could not write its metadata is best repeated with the
// same list, which also takes over its pending mark.
//
// A pending mark is a change that was begun and not yet announced, and the writer that set it may still be running.
// Bump takes the lock of the segment like every other write: when another writer holds it, Bump writes nothing and
// returns [ErrWriterRunning], so it never clears or races the mark of a writer that may still run.
//
// Errors: [ErrUnknownSegment], [ErrReadOnly], [ErrNoPermission], [ErrWriterRunning], [ErrLockLost], [ErrStore],
// [ErrNotAnnounced], [ErrMetaNotWritten], [ErrMetaUnreadable], [ErrMetaKeyType], [ErrUnsupportedFormat].
func (w *Writer) Bump(ctx context.Context, name string) (*Report, error) {
	rep, _, err := w.announceOnly(ctx, name, func(r *run) { r.kind.force = true })

	return rep, err
}
