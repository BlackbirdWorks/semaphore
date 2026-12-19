package segments

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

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
		r.hold.locked = true // it may have been taken: release it by token
		_ = r.unlock(ctx)

		return ctx, fmt.Errorf("take the lock: %w", err)
	}

	if !held {
		return ctx, ErrWriterRunning
	}

	r.hold.locked = true

	keeper, kctx := segmentadmin.StartKeeper(ctx, &segmentadmin.KeeperConfig{
		LockTTL: r.writer.cfg.lockTTL,
		Renew:   r.renewHeld,
	})
	r.hold.keeper = keeper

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

// keepLock stops a call whose lock the keeper found lost or whose renewal got no answer (hold.unproven): the keeper
// renews the lock by time, so a step that blocks (a slow input, a run of empty scan pages) does not lose it. A lost
// lock is [ErrLockLost]: nothing was written yet in a read phase (or the write phase finds out by its own fence).
func (r *run) keepLock(_ context.Context) error {
	// the keeper sets both flags with atomics and never clears them: while neither is set there is nothing to record,
	// so the common call takes no lock
	if !r.hold.keeper.Unproven() && !r.hold.keeper.Lost() {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.hold.keeper.Unproven() {
		r.hold.unproven = true
	}

	if r.hold.keeper.Lost() {
		r.hold.lostLock = true

		return ErrLockLost
	}

	return nil
}

// lockLost tells that a write or the keeper found the lock taken by another writer.
func (r *run) lockLost() bool { return r.hold.lostLock || r.hold.keeper.Lost() }

// lostErr turns the stop that the keeper caused (the context that it cancelled) into [ErrLockLost].
func (r *run) lostErr(err error) error {
	if !r.hold.keeper.Lost() || errors.Is(err, ErrLockLost) {
		return err // a call that the keeper found lost never reports success: what it had to announce was skipped
	}

	r.hold.lostLock = true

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
		r.hold.lostLock = true

		return ErrLockLost
	}

	if err != nil {
		r.hold.unproven = true

		return fmt.Errorf("renew the lock: %w", err)
	}

	return nil
}

// unlock releases the lock, on a context of its own: the one of the call may be the failure.
func (r *run) unlock(ctx context.Context) error {
	if !r.hold.locked {
		return nil
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	r.hold.locked = false

	r.hold.keeper.Stop() // the keeper ends before the lock is released: it does not renew a lock that is gone

	err := r.writer.store.Unlock(cctx, &r.seg.ref, r.token) // the ttl removes a lock that stays
	if err != nil {
		return fmt.Errorf("unlock: %w", err)
	}

	return nil
}
