package mongoexporter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// defaultCloseTimeout bounds the wait for the disconnect of a client when [Exporter.CloseTimeout] is zero.
const defaultCloseTimeout = 10 * time.Second

// errSetupAbandoned is the failure of a flush that waited for a setup that another flush gave up on.
var errSetupAbandoned = errors.New("mongoexporter: the setup of the client was given up")

// setup is the making of the client by one call of Dial, which runs in a goroutine of its own: it can block (a
// mongodb+srv URI is resolved with DNS lookups that take no context) and ends when the driver call returns. Its fields
// are written under the lock of the exporter, and read after done is closed.
type setup struct {
	done      chan struct{}
	db        Database
	err       error
	abandoned bool
}

func (e *Exporter) closeTimeout() time.Duration {
	if e.CloseTimeout <= 0 {
		return defaultCloseTimeout
	}

	return e.CloseTimeout
}

// closeWithin runs closer and waits for it at most limit; it tells whether it ended in time. A closer that outlasts
// the limit ends by itself later, when the driver call returns (the pool is closed either way); a panic of it is
// logged and ends it.
func closeWithin(ctx context.Context, limit time.Duration, closer func()) bool {
	done := make(chan struct{})

	go func() {
		defer close(done)

		_ = panicguard.Call(ctx, "mongoexporter close", closer)
	}()

	timer := time.NewTimer(limit)
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// open returns the client, made at the first flush. The making runs in a goroutine and the flush waits for it or for
// ctx, whichever ends first: a flush whose context ends first fails with the error of the context, and the client of
// that setup, when it arrives, is closed and never stored, so the next flush makes its own. The lock is not held while
// the client is made.
func (e *Exporter) open(ctx context.Context) error {
	e.mu.Lock()

	if e.closed {
		e.mu.Unlock()

		return ErrClosed
	}

	if e.client != nil {
		e.mu.Unlock()

		return nil
	}

	pending := e.pending
	if pending == nil {
		pending = &setup{done: make(chan struct{})}
		e.pending = pending

		go e.runSetup(ctx, pending)
	}

	e.mu.Unlock()

	select {
	case <-pending.done:
	case <-ctx.Done():
		e.mu.Lock()

		select {
		case <-pending.done:
			// it finished in the same moment: take its result
			e.mu.Unlock()
		default:
			pending.abandoned = true

			if e.pending == pending {
				e.pending = nil
			}

			e.mu.Unlock()

			return fmt.Errorf("mongoexporter: connect: %w", errorClass(ctx.Err()))
		}
	}

	if pending.err != nil {
		// the error of the dial may quote the connection string: only its class is kept
		return fmt.Errorf("mongoexporter: connect: %w", errorClass(pending.err))
	}

	return nil
}

// runSetup makes the client with Dial and hands it over, see [Exporter.open]. A client that nobody waits for any more,
// or that arrives after Close, is closed (within the bound) and not stored.
func (e *Exporter) runSetup(ctx context.Context, attempt *setup) {
	var (
		database Database
		err      error
	)

	panicErr := panicguard.Call(ctx, "mongoexporter dial", func() { database, err = e.Dial() })
	if panicErr != nil {
		database, err = nil, panicErr
	}

	e.mu.Lock()

	var discard Database

	switch {
	case attempt.abandoned || e.closed:
		discard, attempt.db, attempt.err = database, nil, errSetupAbandoned
	case err == nil && database == nil:
		attempt.err = errSetupAbandoned
	default:
		attempt.db, attempt.err = database, err
		if err == nil {
			e.client = database
		}
	}

	if e.pending == attempt {
		e.pending = nil
	}

	close(attempt.done)
	e.mu.Unlock()

	if discard != nil {
		_ = closeWithin(context.WithoutCancel(ctx), e.closeTimeout(), discard.Close)
	}
}
