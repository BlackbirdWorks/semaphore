package postgresexporter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "postgresexporter: ". The classes of a failure of the server
// are [store.ErrUnavailable] and [store.ErrReplied].
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("postgresexporter: closed")
	// ErrWrite is wrapped around the failure of the transaction of a flush.
	ErrWrite = errors.New("postgresexporter: write failed")
	// ErrMissingTables is the failure of a flush into a table that does not exist (SQLSTATE 42P01). The text is fixed:
	// it names no table, so that nothing of the connection reaches a log.
	ErrMissingTables = errors.New(
		"postgresexporter: the usage tables do not exist: create them with the statements of the PostgreSQL exporter " +
			"page of the user guide (the relay does not create tables), with the tableName of the entry")
	// ErrInvalidTablePrefix is returned for a table prefix that is not a PostgreSQL name once the table suffix is
	// added.
	ErrInvalidTablePrefix = errors.New("postgresexporter: the table prefix is not a valid PostgreSQL name")
)

// DefaultTablePrefix is the table prefix of an entry that sets none.
const DefaultTablePrefix = "semaphore_usage"

// pruneEvery is the least time between two deletes of expired rows.
const pruneEvery = time.Hour

// defaultPruneTimeout is the upper bound for one expired-row delete when PruneTimeout is zero.
const defaultPruneTimeout = 10 * time.Second

const componentExporter = "exporter"

// Exporter writes usage records to PostgreSQL. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	lastPrune   time.Time
	client      Querier
	dialing     *dialCall
	Dial        func() (Querier, error)
	Now         func() time.Time
	TablePrefix string
	// Timeout bounds the database calls of one flush. Zero means [cloudtimeout.Default].
	Timeout time.Duration
	// PruneTimeout bounds one delete of expired rows, both its context deadline and PostgreSQL's statement_timeout.
	// Zero uses the smaller of 10 seconds and Timeout.
	PruneTimeout      time.Duration
	HourlyRetention   time.Duration
	DailyRetention    time.Duration
	LastUsedRetention time.Duration
	mu                sync.Mutex
	closed            bool
	pruning           bool
	pruneFailing      bool
	skipping          bool
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// The exporter closes as an [io.Closer]: callers hold it as one, so the signature of Close is part of the API.
var _ io.Closer = (*Exporter)(nil)

// Close closes the client, if one was made. Exports after it fail with [ErrClosed]; a second Close does nothing. It
// returns nil.
func (e *Exporter) Close() error {
	e.mu.Lock()

	e.closed = true

	client := e.client
	e.client = nil

	e.mu.Unlock()

	// the client closes without the lock: Close waits for the connections in use, and Export must not wait for it
	if client != nil {
		client.Close()
	}

	return nil
}

// Export writes the records in one transaction, then deletes the expired rows when the last delete is an hour old.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	names, err := tablesOf(e.TablePrefix)
	if err != nil {
		return err
	}

	now := e.clockNow()

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	})
	if err != nil {
		return fmt.Errorf("postgresexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		return nil
	}

	return e.connect(ctx, func(client Querier) error {
		stmts, skipped := names.upserts(batch)
		e.noteSkipped(ctx, skipped)

		if len(stmts) > 0 {
			writeErr := boundedWith(ctx, client, e.flushTimeout(), stmts)
			if writeErr != nil {
				return fmt.Errorf("%w: %w", ErrWrite, errorClass(writeErr))
			}
		}

		e.prune(ctx, client, names, now)

		return nil
	})
}

// errDialAborted is what the flushes that wait for a dial get when the dial ended without a result (a panic).
var errDialAborted = errors.New("postgresexporter: the dial did not finish")

// dialCall is the one dial in flight: the callers that come meanwhile wait on done.
type dialCall struct {
	err  error
	done chan struct{}
}

// connect runs use with the client, made when there is none. The lock is held to read and to set the client, never
// while the dial runs: a slow database must not hold [Exporter.Close]. One dial is in flight at a time: the other
// flushes wait for its result (or for their context), so no second connection is opened. When Close came during the
// dial, the client made is closed and never stored.
func (e *Exporter) connect(ctx context.Context, use func(Querier) error) error {
	for {
		e.mu.Lock()

		if e.closed {
			e.mu.Unlock()

			return ErrClosed
		}

		if e.client != nil {
			client := e.client
			e.mu.Unlock()

			return use(client)
		}

		call := e.dialing
		owner := call == nil

		if owner {
			call = &dialCall{done: make(chan struct{})}
			e.dialing = call
		}

		e.mu.Unlock()

		if owner {
			return e.dialAndUse(call, use)
		}

		select {
		case <-call.done:
		case <-ctx.Done():
			return fmt.Errorf("postgresexporter: connect: %w", context.Cause(ctx))
		}

		if call.err != nil {
			return call.err
		}
	}
}

// dialAndUse dials as the one dialer, then wakes the flushes that wait for the dial.
func (e *Exporter) dialAndUse(call *dialCall, use func(Querier) error) error {
	// The reservation is settled on every exit of the dial: when the dial panics, the panic goes on, and the flushes
	// that wait get an error, so the next flush dials again.
	completed := false

	defer func() {
		if completed {
			return
		}

		e.mu.Lock()
		e.dialing = nil
		call.err = errDialAborted
		e.mu.Unlock()
		close(call.done)
	}()

	made, err := e.Dial()
	completed = true

	e.mu.Lock()
	e.dialing = nil

	closed := e.closed

	switch {
	case err != nil:
		// the error of the dial may quote the connection string: only its class is kept
		call.err = fmt.Errorf("postgresexporter: connect: %w", errorClass(err))
	case !closed:
		e.client = made
	}

	e.mu.Unlock()
	close(call.done)

	switch {
	case call.err != nil:
		return call.err
	case closed:
		made.Close()

		return ErrClosed
	}

	return use(made)
}

func (e *Exporter) flushTimeout() time.Duration {
	if e.Timeout > 0 {
		return e.Timeout
	}

	return cloudtimeout.Default
}

func (e *Exporter) pruneTimeout() time.Duration {
	if e.PruneTimeout > 0 {
		return e.PruneTimeout
	}

	return min(defaultPruneTimeout, e.flushTimeout())
}

// boundedWith runs the statements in one transaction, within the given timeout.
func boundedWith(ctx context.Context, client Querier, timeout time.Duration, stmts []statement) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return write(ctx, client, stmts)
}

// noteSkipped logs when a flush first leaves out flags that PostgreSQL cannot hold, and when a flush has none again;
// a flush that leaves out some while the last did too logs nothing. The record holds the count, never a name.
func (e *Exporter) noteSkipped(ctx context.Context, skipped int) {
	e.mu.Lock()
	changed := (skipped > 0) != e.skipping
	e.skipping = skipped > 0
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if skipped > 0 {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter leaves out flags whose flag set or key the tables cannot store "+
				"(invalid UTF-8, a NUL byte or over 1024 bytes)",
			slog.Int("flags", skipped),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter has no flags it must leave out again")
}

func (e *Exporter) clockNow() time.Time {
	if e.Now != nil {
		return e.Now().UTC()
	}

	return clock.Now().UTC()
}

// prune deletes the expired rows when the last delete is an hour old. The flush is committed, so a failure of the
// delete is never returned (the batch would be sent, and counted, again): it is logged when it starts and when it
// ends, and the next flush tries again.
func (e *Exporter) prune(ctx context.Context, client Querier, names tables, now time.Time) {
	// the check and the claim are one step under the lock: of concurrent flushes only one runs the delete that is due
	e.mu.Lock()
	due := !e.pruning && (e.lastPrune.IsZero() || now.Sub(e.lastPrune) >= pruneEvery)
	e.pruning = e.pruning || due
	e.mu.Unlock()

	if !due {
		return
	}

	// the claim ends with the delete, whatever its outcome (also a panic of a statement)
	defer func() {
		e.mu.Lock()
		e.pruning = false
		e.mu.Unlock()
	}()

	pt := e.pruneTimeout()

	err := boundedWith(ctx, client, pt, names.deletes(now, pt))
	if err != nil && ctx.Err() != nil {
		// the flush ended (a shutdown): the end of a context is no failure of the store
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if err == nil {
		e.lastPrune = now
	}

	changed := (err != nil) != e.pruneFailing
	e.pruneFailing = err != nil

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if err != nil {
		logger.LogAttrs(ctx, slog.LevelWarn, "the usage exporter could not delete the expired rows",
			slogkit.Err(errorClass(err)))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter deletes the expired rows again")
}
