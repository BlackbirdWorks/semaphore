package notification

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

var _ Service = (*Dispatcher)(nil)

// Service dispatches flag change notifications to the notifiers.
type Service interface {
	// Close waits for the sends in flight within ctx; see [Dispatcher.Close].
	Close(ctx context.Context) error
	Notify(ctx context.Context, oldCache, newCache map[string]flagdef.Flag)
}

// DefaultCloseTimeout is how long [Dispatcher.Close] lets the sends in flight finish before it cancels them. It is the
// drain timeout of the notifiers of the relay (10 seconds).
const DefaultCloseTimeout = 10 * time.Second

// Dispatcher is the default Service implementation.
type Dispatcher struct {
	// cancels are the cancel functions of the sends in flight, by number; Close calls them when its bound passes.
	cancels      map[uint64]context.CancelFunc
	Notifiers    []notifier.Notifier
	sends        ctxwait.Group
	closeTimeout time.Duration
	next         uint64
	mu           sync.Mutex
	closed       bool
}

// DispatcherOption configures a [Dispatcher].
type DispatcherOption func(*Dispatcher)

// WithCloseTimeout sets how long Close waits for the sends in flight before it cancels them; zero or less cancels at
// once. The default is [DefaultCloseTimeout].
func WithCloseTimeout(timeout time.Duration) DispatcherOption {
	return func(c *Dispatcher) { c.closeTimeout = timeout }
}

// NewDispatcher returns a notification service that sends flag changes to the notifiers.
func NewDispatcher(notifiers []notifier.Notifier, opts ...DispatcherOption) *Dispatcher {
	disp := &Dispatcher{
		Notifiers:    notifiers,
		cancels:      map[uint64]context.CancelFunc{},
		closeTimeout: DefaultCloseTimeout,
	}

	for _, opt := range opts {
		opt(disp)
	}

	return disp
}

// Notify is sending the notification to the notifiers.
// oldCache is the old cache of the flags.
// newCache is the new cache of the flags.
// log is the logger to use.
// Once [Dispatcher.Close] has begun, Notify sends nothing: the caller gets no notification for that change. The sends
// that were admitted before Close are the ones it drains.
func (c *Dispatcher) Notify(ctx context.Context, oldCache, newCache map[string]flagdef.Flag) {
	diff := c.getDifferences(oldCache, newCache)
	if !diff.HasDiff() {
		return
	}

	// the sends are background work: the logger of the call is their logger, with the component
	base := logctx.With(context.WithoutCancel(ctx), logctx.Component(logctx.From(ctx), "notification"))

	// the check and the admission of the sends are one step under the lock, and Close sets the flag under the same
	// lock: no send is admitted after the pass that cancels them
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	for _, notif := range c.Notifiers {
		sendCtx, cancel := context.WithCancel(base)
		id := c.register(cancel)

		c.sends.Go(func() {
			defer c.forget(id)

			// a panic of a notifier is the failed send of that notifier: the others and the next change are not affected
			var err error

			perr := panicguard.Call(sendCtx, "notifier send", func() { err = notif.Notify(sendCtx, diff) })
			if perr != nil {
				err = perr
			}

			if err != nil {
				logctx.From(sendCtx).ErrorContext(sendCtx, "error while calling the notifier", slog.Any("error", err))
			}
		})
	}
}

// Close stops the notification service: it waits for the sends in flight, and when they have not ended within the
// close timeout it cancels their context and waits for them to return. A send that was started before Close is
// delivered, unless the notifier is still busy when the bound passes. The wait after the cancel ends with ctx: when
// ctx ends first, the error wraps its cause and says how many sends were still running (a notifier that ignores its
// context keeps running).
func (c *Dispatcher) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()

	grace, cancel := context.WithTimeout(ctx, max(c.closeTimeout, 0))
	defer cancel()

	if c.sends.Wait(grace) == nil {
		return nil
	}

	c.cancelAll()

	err := c.sends.Wait(ctx)
	if err != nil {
		return fmt.Errorf("waiting for the notifier sends: %w", err)
	}

	return nil
}

// register keeps the cancel function of a send until it ends. The caller holds the lock.
func (c *Dispatcher) register(cancel context.CancelFunc) uint64 {
	c.next++
	c.cancels[c.next] = cancel

	return c.next
}

// forget ends a send: its context is released.
func (c *Dispatcher) forget(id uint64) {
	c.mu.Lock()
	cancel := c.cancels[id]
	delete(c.cancels, id)
	c.mu.Unlock()

	cancel()
}

// cancelAll cancels the sends in flight.
func (c *Dispatcher) cancelAll() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, cancel := range c.cancels {
		cancel()
	}
}

// getDifferences is checking what are the difference in the updated cache.
func (*Dispatcher) getDifferences(
	oldCache, newCache map[string]flagdef.Flag) notifier.DiffCache {
	diff := notifier.DiffCache{
		Deleted: map[string]flagdef.Flag{},
		Added:   map[string]flagdef.Flag{},
		Updated: map[string]notifier.DiffUpdated{},
	}

	for key := range oldCache {
		newFlag, inNewCache := newCache[key]

		oldFlag := oldCache[key]
		if !inNewCache {
			diff.Deleted[key] = oldFlag

			continue
		}

		if !cmp.Equal(oldCache[key], newCache[key]) {
			diff.Updated[key] = notifier.DiffUpdated{
				Before: oldFlag,
				After:  newFlag,
			}
		}
	}

	for key := range newCache {
		if _, inOldCache := oldCache[key]; !inOldCache {
			f := newCache[key]
			diff.Added[key] = f
		}
	}

	return diff
}
