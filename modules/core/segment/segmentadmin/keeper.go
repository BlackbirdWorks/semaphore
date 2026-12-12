package segmentadmin

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// LockRenewDivisor is the share of the life of a lock after which a [Keeper] renews it: a third.
const LockRenewDivisor = 3

// Ticker makes the ticks of a [Keeper]: the channel that delivers one tick for every interval, and the function that
// stops it. [poller.NewTicker] is the production one; a test passes a channel that it drives.
type Ticker func(interval time.Duration) (<-chan time.Time, func())

// KeeperConfig sets a [Keeper].
type KeeperConfig struct {
	// Renew pushes the life of the lock forward through the fenced renewal of the store. It tells whether the lock is
	// still the run's. An error is a renewal that got no answer (the network): the keeper tries again at the next tick.
	Renew func(ctx context.Context) (bool, error)
	// Ticker makes the ticks. Nil means [poller.NewTicker].
	Ticker Ticker
	// LockTTL is the life of the lock; the keeper renews it every third of it.
	LockTTL time.Duration
}

// Keeper keeps the lock of one run alive while the run works, however long one step of it blocks (a slow input, a long
// run of empty scan pages): a goroutine renews the lock every third of its life, through the same fenced renewal as the
// writes. A renewal that finds the lock lost cancels the context of the run, so that it stops early; one that gets no
// answer is tried again at the next tick.
type Keeper struct {
	cancel   context.CancelCauseFunc
	wg       sync.WaitGroup
	lost     atomic.Bool
	unproven atomic.Bool
	renewals atomic.Int64
}

// StartKeeper starts the renewal of a lock that the run holds. It returns the keeper and the context that the run
// uses from now on: it ends when the parent ends, when the lock is lost, or when [Keeper.Stop] is called.
func StartKeeper(ctx context.Context, cfg *KeeperConfig) (*Keeper, context.Context) {
	kctx, cancel := context.WithCancelCause(ctx)
	keeper := &Keeper{cancel: cancel}

	newTicker := cfg.Ticker
	if newTicker == nil {
		newTicker = poller.NewTicker
	}

	ticks, stop := newTicker(max(cfg.LockTTL/LockRenewDivisor, time.Millisecond))

	keeper.wg.Go(func() {
		defer stop()

		err := poller.Run(kctx, &poller.Config{Ticks: ticks}, func(tctx context.Context) error {
			return keeper.tick(tctx, cfg.Renew)
		})
		// the end of the context is the normal end of the loop; only a refused schedule is a failure (it cannot happen
		// today: the ticks are given), logged so that a later change cannot fail silently
		if poller.Refused(err) {
			logctx.From(ctx).LogAttrs(ctx, slog.LevelError, "the lock keeper did not run: the lock is not renewed",
				slog.Any("error", err))
		}
	})

	return keeper, kctx
}

// Stop ends the renewal and waits for it. It is safe to call twice and on a nil keeper.
func (k *Keeper) Stop() {
	if k == nil {
		return
	}

	k.cancel(context.Canceled)
	k.wg.Wait()
}

// Lost tells that a renewal found the lock taken by another run or ended.
func (k *Keeper) Lost() bool { return k != nil && k.lost.Load() }

// Unproven tells that a renewal got no answer about the lock at least once.
func (k *Keeper) Unproven() bool { return k != nil && k.unproven.Load() }

// Renewals is the renewals that the lock got from the keeper.
func (k *Keeper) Renewals() int64 {
	if k == nil {
		return 0
	}

	return k.renewals.Load()
}

func (k *Keeper) tick(ctx context.Context, renew func(ctx context.Context) (bool, error)) error {
	held, err := renew(ctx)
	if err != nil {
		k.unproven.Store(true)

		return err // tried again at the next tick; the write scripts fence meanwhile
	}

	if !held {
		k.lost.Store(true)
		k.cancel(ErrLockLost)

		return poller.ErrStop
	}

	k.renewals.Add(1)

	return nil
}
