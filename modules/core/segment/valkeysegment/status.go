package valkeysegment

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Status is a snapshot of the health of the provider.
type Status struct {
	// LastFailure is the class of the failure of the last call, ClassNone when it succeeded.
	LastFailure Class
	// Ready is true once Init or a call succeeded.
	Ready bool
	// Closed is true after Shutdown.
	Closed bool
	// Transaction is true while the commands of a call run in MULTI/EXEC (Options.Atomic). It is turned off, with
	// one warning, when Atomic was not set and the store denies MULTI or EXEC, and back on, with one line, when a
	// try (first after a minute, then at twice the wait, to 15 minutes) shows that the store allows them.
	Transaction bool
	// MetadataDenied is true while the store denies the read of the metadata of the segments that follow it (no
	// HMGET): the same schedule of tries turns it back to false when the permission is granted.
	MetadataDenied bool
	// TransactionTries is the number of tries to turn the transaction back on that have ended. A try is one
	// MULTI/EXEC round trip made in the background; it is not counted in the round trips of an evaluation.
	TransactionTries uint64
}

// Status returns a snapshot of the health of the provider.
func (p *Provider) Status() Status {
	return Status{
		LastFailure: Class(p.lastFail.Load()), //nolint:gosec // G115: only record stores a Class
		Ready:       p.ready.Load(),
		Closed:      p.closed.Load(),
		Transaction: p.tx.Load(),

		MetadataDenied:   p.metaOff.Load(),
		TransactionTries: p.txTries.Load(),
	}
}

// Capabilities implements [segment.Provider]: the provider starts, stops and reports on its store, and answers the
// existence check of its segments.
func (p *Provider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: p, Shutdowner: p, Existencer: p, Health: p, Atomic: p, Reconnect: p}
}

// Health implements [segment.HealthReporter].
func (p *Provider) Health() segment.Health {
	health := segment.Health{Ready: p.ready.Load(), Closed: p.closed.Load()}

	if class := Class(p.lastFail.Load()); class != ClassNone { //nolint:gosec // G115: only record stores a Class
		health.Failure = class.String()
	}

	return health
}

// AtomicExistence implements [segment.AtomicExistencer]: true when missingKey is unknown and the check is on
// (Options.Atomic), so the EXISTS and the SMISMEMBER of a set are one MULTI/EXEC. With missingKey notMember no
// existence check is sent and it is false.
func (p *Provider) AtomicExistence() bool { return p.tx.Load() && p.checksKeys }

// Shutdown marks the provider closed, so no new call starts, waits for the calls in flight until ctx ends, and then
// closes the client when the provider owns it (see Dial). The close runs in the background: Shutdown returns the error
// of ctx when ctx ends first, in the wait for the calls or in the close, and the late close ends by itself. When ctx
// ends first it ends the calls in flight: no call sends a command after Shutdown returns. A second call waits for the
// same calls and closes nothing again.
func (p *Provider) Shutdown(ctx context.Context) error {
	p.admitMu.Lock()
	p.closed.Store(true)
	p.admitMu.Unlock()
	// a reconnect in flight ends now: Shutdown does not wait for it
	p.revive.stopOnce.Do(func() { close(p.revive.stop) })

	var waitErr error

	if p.inflight.Wait(ctx) != nil {
		waitErr = fmt.Errorf("valkey segment: shutdown: %w", ctx.Err())
	}

	p.stopStore()

	// valkey-go can wait for its own timer when it closes a connection of a silent peer: the close runs in the
	// background and Shutdown returns at the deadline. The close happens once and ends by itself.
	select {
	case <-p.startClose(context.WithoutCancel(ctx)):
		return errors.Join(waitErr, p.closeErr)
	case <-ctx.Done():
		if waitErr == nil {
			waitErr = fmt.Errorf("valkey segment: shutdown: close: %w", ctx.Err())
		}
	}

	return waitErr
}

// startClose starts the close of the owned client, once, in the background, and returns the channel that is closed
// when it has ended. A client with no owner is closed already.
func (p *Provider) startClose(ctx context.Context) <-chan struct{} {
	p.closeOnce.Do(func() {
		p.closeDone = make(chan struct{})

		if p.closer == nil {
			close(p.closeDone)

			return
		}

		go func() {
			defer close(p.closeDone)

			p.closeErr = panicguard.Call(ctx, "valkey segment close", p.closer)
		}()
	})

	return p.closeDone
}
