package segments

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/segbridge"
)

var _ segbridge.Access[Report, CallOption] = access{}

// access is the implementation that [Writer.Bridge] offers.
type access struct{ w *Writer }

// Bridge is the hook that the semaphore CLI uses for crash recovery of a swap. Code outside this module cannot call it
// (its parameter types are internal) and should use [Writer.Set], [Writer.Add], [Writer.Remove] and [Writer.Diff].
func (w *Writer) Bridge(op segbridge.Op[Report, CallOption]) {
	op.Run(access{w: w})
}

// BeforeWrite is the call option of a step that runs under the lock before the first write.
func (access) BeforeWrite(step func(ctx context.Context) error) CallOption {
	return func(c *callConfig) { c.beforeWrite = step }
}

// MarkPending sets a pending mark of its own on a segment whose members are about to be changed by code that does not
// go through the writer (a swap import of the CLI), and returns it. Pass it to Record once the change is made: when
// the record then fails, the mark is what lets a repeat of the call, or a bump, repair the metadata. A mark that was
// there (an earlier change that was not announced) is replaced, and the returned mark remembers that, so that Record
// announces for both. It takes no lock: the lock belongs to the call that changes members, and token is the token that
// the caller holds it with; the store sets the mark only while that token holds a live lock. When it fails nothing is
// written and the error wraps [ErrNotMarked] (and [ErrLockLost] for a lock that is not the token's).
func (a access) MarkPending(ctx context.Context, name, token string) (segbridge.Mark, error) {
	r, err := a.w.begin(name, nil)
	if err != nil {
		return segbridge.Mark{}, err
	}

	if token == "" {
		return segbridge.Mark{}, fmt.Errorf("%w: a pending mark needs the token of the caller's lock", ErrBadOptions)
	}

	r.token = token // the lock of the caller: the store checks it in the step that writes the mark

	id, err := newToken(versionBytes)
	if err != nil {
		return segbridge.Mark{}, err
	}

	replaced, err := a.w.setPending(ctx, r.lease(), r.seg.metaKey, id)
	if errors.Is(err, ErrUnsupportedFormat) {
		return segbridge.Mark{}, fmt.Errorf("segment %s: %w", r.seg.ref.Name, err)
	}

	if r.refused(err) {
		return segbridge.Mark{}, fmt.Errorf("%w: %w: %w", ErrLockLost, ErrNotMarked, r.seg.markFailure(err))
	}

	if err != nil {
		return segbridge.Mark{}, fmt.Errorf("%w: %w", ErrNotMarked, r.seg.markFailure(err))
	}

	return segbridge.Mark{ID: id, Replaced: replaced}, nil
}

// Record writes the metadata of a segment whose members were changed by code that does not go through the writer: the
// version counts up, the member count is the true one and the mark is cleared. The mark is the one that MarkPending
// returned for this change: only that id is cleared, by comparison. Record sends the one signal that [Writer.Set]
// sends: it writes the version key of a snapshot segment that declares one (a lookup segment never gets an automatic
// key write, [Writer.Bump] writes it), and the metadata version is the signal of every segment. keyWritten tells that
// the change wrote the version key itself. When the store holds a mark that came after MarkPending (another writer's
// change that was not announced), Record always announces, so that one signal covers every change that is not told
// yet, and ends that other mark by the id that it read (adopted is then true). A mark that MarkPending replaced was
// set before the change, so the signal of the change covers it. A mark that another writer sets later is never
// cleared. A read of the metadata that fails is an error and nothing is written. The lock rules are those of
// [Writer.Bump].
//
// The zero mark is refused with [segbridge.ErrNoPendingMark]. A mark that is no longer in the store, with no other
// mark there, has been ended already (by a record or a bump of this change, or by another writer that announced it):
// Record then writes nothing and returns nil, so calling it twice with one mark counts the metadata up once.
func (a access) Record(
	ctx context.Context, name string, mark segbridge.Mark, keyWritten bool,
) (*Report, bool, error) {
	if mark.ID == "" {
		return nil, false, segbridge.ErrNoPendingMark
	}

	return a.w.announceOnly(ctx, name, func(r *run) {
		r.kind.keyDone = keyWritten
		r.kind.record = true
		r.pend.pending, r.pend.replaced = mark.ID, mark.Replaced
	})
}

// Unmark removes the mark of a change that provably did not happen. It clears the id of the mark by comparison, so a
// mark of another writer stays, and it does nothing for a mark that replaced another one (that change may not be
// announced: the next call announces, which costs one spare signal and never loses one).
func (a access) Unmark(ctx context.Context, name string, mark segbridge.Mark) error {
	r, err := a.w.begin(name, nil)
	if err != nil {
		return err
	}

	if mark.ID == "" {
		return segbridge.ErrNoPendingMark
	}

	if mark.Replaced {
		return nil
	}

	ctx, err = r.start(ctx)
	if err != nil {
		return fmt.Errorf("%w: take the lock: %w", ErrMetaNotWritten, err)
	}

	//nolint:errcheck // best-effort lock release during teardown
	defer func() { _ = r.unlock(ctx) }()

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	err = a.w.store.ClearPending(fctx, r.lease(), r.seg.metaKey, mark.ID)
	if err != nil {
		return fmt.Errorf("%w: clear the pending mark: %w", ErrMetaNotWritten, err)
	}

	return nil
}
