package postgresexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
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

const componentExporter = "exporter"

// Exporter writes usage records to PostgreSQL. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a database that is down at start does not stop the relay.
	Dial func() (Querier, error)
	// Now is the clock of the expiry of the rows and of the hourly delete; nil takes [clock.Now].
	Now    func() time.Time
	client Querier
	// TablePrefix starts the names of the two tables. Empty takes [DefaultTablePrefix].
	TablePrefix string
	// HourlyRetention is how long after its end an hourly bucket lives; zero turns hourly buckets off.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero turns daily buckets off.
	DailyRetention time.Duration
	// LastUsedRetention is how long after the flush that wrote it a last use stays; zero never expires it.
	LastUsedRetention time.Duration

	mu     sync.Mutex
	closed bool
	// lastPrune is when the expired rows were last deleted, the zero time before the first delete.
	lastPrune time.Time
	// pruneFailing is true while the last delete failed: the log line is for the change.
	pruneFailing bool
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.closed = true

	client := e.client
	e.client = nil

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

	client, err := e.connect()
	if err != nil {
		return err
	}

	err = write(ctx, client, names.upserts(batch))
	if err != nil {
		return fmt.Errorf("%w: %w", ErrWrite, errorClass(err))
	}

	e.prune(ctx, client, names, now)

	return nil
}

// connect gives the client, made at the first call.
func (e *Exporter) connect() (Querier, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil, ErrClosed
	}

	if e.client != nil {
		return e.client, nil
	}

	client, err := e.Dial()
	if err != nil {
		return nil, fmt.Errorf("postgresexporter: connect: %w", err)
	}

	e.client = client

	return client, nil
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
	e.mu.Lock()
	due := e.lastPrune.IsZero() || now.Sub(e.lastPrune) >= pruneEvery
	e.mu.Unlock()

	if !due {
		return
	}

	err := write(ctx, client, names.deletes(now))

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
			slog.String("error", errorClass(err).Error()))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter deletes the expired rows again")
}
