package mongoexporter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// defaultCloseTimeout bounds the wait for the disconnect of a client when [Exporter.CloseTimeout] is zero. The
// disconnect of the driver takes, in the worst case, the graceful wait for the connections in use (closeTimeout, the
// deadline that [ClientDatabase.Close] gives it) and then the end of the monitor of the server: when Disconnect races
// the start of a heartbeat, the driver drops its cancel signal and the monitor ends only when the awaitable hello
// returns, after the heartbeat interval of the driver (10 seconds by default). The bound covers both and a margin, so
// that a shutdown with nothing wrong does not report [ErrCloseTimeout].
const defaultCloseTimeout = closeTimeout + driverHeartbeat + 5*time.Second

// driverHeartbeat is the default heartbeat interval of the driver, the longest wait of its monitor for a hello.
const driverHeartbeat = 10 * time.Second

// errNoClient is the failure of a setup whose Dial returned neither a client nor an error.
var errNoClient = errors.New("mongoexporter: the setup made no client")

// setup is the making of the client by one call of Dial, which runs in a goroutine of its own: it can block (a
// mongodb+srv URI is resolved with DNS lookups that take no context) and ends when the driver call returns. The error
// is written before done is closed and read after.
type setup struct {
	done chan struct{}
	err  error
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

		errlog.Debug(ctx, "panicguard.Call", panicguard.Call(ctx, "mongoexporter close", closer))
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

// open makes sure the exporter has its client, made at the first flush. At most one setup is in flight: a flush that
// finds one waits for it. The wait ends with the setup or with ctx, whichever comes first; a flush whose context ends
// first fails with the error of the context and leaves the setup running, whose result belongs to the exporter: a
// client that arrives is kept for the next flush, unless Close came first (then it is closed). A setup that fails is
// forgotten, so the next flush dials again. The lock is not held while the client is made.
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

	attempt := e.pending
	if attempt == nil {
		attempt = &setup{done: make(chan struct{})}
		e.pending = attempt

		go e.runSetup(context.WithoutCancel(ctx), attempt)
	}

	e.mu.Unlock()

	select {
	case <-attempt.done:
	case <-ctx.Done():
		return fmt.Errorf("mongoexporter: connect: %w", errorClass(ctx.Err()))
	}

	e.mu.Lock()
	closed := e.closed
	e.mu.Unlock()

	if closed {
		return ErrClosed
	}

	if attempt.err != nil {
		// the error of the dial may quote the connection string: only its class is kept
		return fmt.Errorf("mongoexporter: connect: %w", errorClass(attempt.err))
	}

	return nil
}

// runSetup makes the client with Dial and hands it to the exporter, see [Exporter.open]. A client that arrives after
// Close is closed (within the bound) and not stored.
func (e *Exporter) runSetup(ctx context.Context, attempt *setup) {
	var (
		database Database
		err      error
	)

	panicErr := panicguard.Call(ctx, "mongoexporter dial", func() { database, err = e.Dial() })
	if panicErr != nil {
		database, err = nil, panicErr
	}

	if err == nil && database == nil {
		err = errNoClient
	}

	e.mu.Lock()

	var discard Database

	switch {
	case e.closed:
		discard = database
	case err == nil:
		e.client = database
	}

	attempt.err = err

	if e.pending == attempt {
		e.pending = nil
	}

	close(attempt.done)
	e.mu.Unlock()

	if discard != nil {
		_ = closeWithin(ctx, e.closeTimeout(), discard.Close)
	}
}
