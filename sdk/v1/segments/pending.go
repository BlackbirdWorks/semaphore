package segments

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// markPending records in the store, before the first write of the call, that a change is under way and not yet
// announced. A writer that dies after its writes leaves the mark, and the next call of any writer signals.
func (r *run) markPending(ctx context.Context) error {
	if r.pend.pending != "" || r.call.dryRun {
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
	if errors.Is(err, ErrUnsupportedFormat) {
		return fmt.Errorf("segment %s: %w", r.seg.ref.Name, err)
	}

	if r.refused(err) { // the first write of the call is refused by the store: nothing at all was changed
		return fmt.Errorf("%w: %w: %w", ErrLockLost, ErrNotMarked, r.seg.markFailure(err))
	}

	if err != nil {
		return fmt.Errorf("%w: mark the change pending: %w", ErrNotMarked, r.seg.markFailure(err))
	}

	// the store reports what the write replaced, in the same step: a mark that came after the read above is noted too
	r.pend.inherited = r.pend.inherited || replaced
	r.pend.pending = id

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

	r.pend.pending, r.pend.inherited = meta.Pending, true

	return nil
}

// dropPending removes the mark of a call that wrote nothing new. A failure leaves it: the next call signals once more,
// which is harmless.
func (r *run) dropPending(ctx context.Context) {
	if r.pend.pending == "" {
		return
	}

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	if r.lockLost() {
		return // the lock is not ours: the mark stays for the next writer
	}

	//nolint:errcheck // best-effort pending marker cleanup after apply
	_ = r.writer.store.ClearPending(fctx, r.lease(), r.seg.metaKey, r.pend.pending)
}

// seePending reads the pending mark that a signal that began no change of its own ends: the mark that it clears is the
// one that it saw, so a newer one that a change sets meanwhile stays. A read that fails is an error and nothing is
// written: it does not say that there is no mark, and a signal that went on would leave an older mark behind. A record
// that cannot be decoded ([ErrBadMeta]) is the exception: the store answered, the record is what the signal rewrites,
// and no mark can be read from it, so none is cleared (a mark stays for the next call to announce).
func (r *run) seePending(ctx context.Context) error {
	if r.pend.pending != "" {
		return nil
	}

	meta, _, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if errors.Is(err, ErrBadMeta) {
		return nil
	}

	if err != nil {
		return r.seg.unreadable("read the pending mark", err)
	}

	r.pend.pending = meta.Pending

	return nil
}

// settleRecord decides what a record ends. The mark of the call is cleared when it is still the one in the store. A
// mark that is not the call's own (a change of another writer that was not announced) makes the call announce, and is
// the one that it clears, by the id that it read: the announcement covers that change too. A mark that the call's
// own mark replaced was set before the change that is recorded, so the one signal of that change covers it: with
// the key-written flag of the record the key is not written again.
//
// It returns true when there is nothing to record: the mark of the call is gone and no other is there. A read that
// fails is an error and nothing is written: it does not say that the mark is gone, and a write on that guess would
// count the metadata up and announce a second time.
func (r *run) settleRecord(ctx context.Context) (bool, error) {
	own := r.pend.pending

	meta, _, err := r.writer.store.Meta(ctx, r.seg.metaKey)
	if err != nil {
		return false, r.seg.unreadable("read the pending mark", err)
	}

	switch {
	case meta.Pending == "":
		return true, nil
	case meta.Pending != own:
		r.pend.adopted = true
		r.pend.pending = meta.Pending
		r.kind.record, r.kind.keyDone = false, false
	case r.pend.replaced:
		// the older mark was set before the caller's own write, so that write (and its version key) covers that change
		// too: only a mark that came after MarkPending may postdate the key
		r.kind.record = false
	}

	return false, nil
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

func (w *Writer) announceOnly(ctx context.Context, name string, mode func(*run)) (*Report, bool, error) {
	r, err := w.begin(name, nil)
	if err != nil {
		return nil, false, err
	}

	mode(r)

	ctx, err = r.start(ctx)
	if err != nil {
		return r.rep, false, err
	}

	//nolint:errcheck // best-effort lock release during teardown
	defer func() { _ = r.unlock(ctx) }()

	err = r.signal(ctx)

	return r.rep, r.pend.adopted, err
}
