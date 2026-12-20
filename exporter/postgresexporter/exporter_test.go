package postgresexporter_test

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

const insertStatement = "INSERT"

// The exporter stays an [io.Closer], as its Close returned an error before.
var _ io.Closer = (*postgresexporter.Exporter)(nil)

var (
	errDial    = errors.New("dial refused")
	errRefused = errors.New("refused")
)

func newExporter(s *stub, dials *atomic.Int32, clock *testClock) *postgresexporter.Exporter {
	return &postgresexporter.Exporter{
		Dial: dialTo(s, dials), Now: clock.Now, TablePrefix: "p",
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}
}

func TestExporter_Export_Statements(t *testing.T) {
	t.Parallel()

	last := now().Add(-30 * time.Second)

	tests := []struct {
		name      string
		mutate    func(*postgresexporter.Exporter)
		events    []exporter.ExportableEvent
		wantFile  string
		wantKinds []string
	}{
		{
			name: "both bucket kinds and the last use, in any order of arrival",
			events: []exporter.ExportableEvent{
				usageEvent("b", "g", 1, last), usageEvent("a", "f2", 2, last), usageEvent("a", "f1", 3, last),
				usageEvent("a", "f1", 4, last.Add(-time.Second)),
			},
			wantFile:  "export_both.txt",
			wantKinds: []string{kindBegin, kindExec, kindExec, kindCommit},
		},
		{
			name:      "hourly buckets off",
			mutate:    func(e *postgresexporter.Exporter) { e.HourlyRetention = 0 },
			events:    []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile:  "export_daily_only.txt",
			wantKinds: []string{kindBegin, kindExec, kindExec, kindCommit},
		},
		{
			name: "a last use retention of zero never expires and the default prefix is used",
			mutate: func(e *postgresexporter.Exporter) {
				e.LastUsedRetention = 0
				e.TablePrefix = ""
			},
			events:    []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile:  "export_never_expires.txt",
			wantKinds: []string{kindBegin, kindExec, kindExec, kindCommit},
		},
		{
			name:      "an odd prefix is quoted as an identifier",
			mutate:    func(e *postgresexporter.Exporter) { e.TablePrefix = `a"; DROP TABLE x; --` },
			events:    []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile:  "export_quoted_prefix.txt",
			wantKinds: []string{kindBegin, kindExec, kindExec, kindCommit},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			exp := newExporter(conn, &dials, newClock(now()))

			if tt.mutate != nil {
				tt.mutate(exp)
			}

			// the delete of the first flush follows the upserts: it is not part of what this row says
			require.NoError(t, exp.Export(t.Context(), tt.events))

			upserts := conn.statements()[:2]
			fixture.Assert(t, fixturesFS, tt.wantFile, render(upserts))
			assert.Equal(t, tt.wantKinds, conn.kinds()[:len(tt.wantKinds)])
		})
	}
}

func TestExporter_Export_NoWork(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []exporter.ExportableEvent
	}{
		{name: "no events"},
		{name: "only records of a count of zero", events: []exporter.ExportableEvent{usageEvent("a", "f", 0, now())}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			exp := newExporter(conn, &dials, newClock(now()))

			require.NoError(t, exp.Export(t.Context(), tt.events))
			assert.Zero(t, dials.Load(), "nothing to write: the database is not dialled")
			assert.Empty(t, conn.seen())
		})
	}
}

func TestExporter_Export_Errors(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("c2VjcmV0LXRhYmxlLWFuZC1ob3N0")

	refused := &net.OpError{Op: "dial", Err: fmt.Errorf("%w %s", errRefused, secret)}
	replied := func(code string) error {
		return &pgconn.PgError{Code: code, Message: "relation " + secret + " denied", Detail: secret, Hint: secret}
	}

	tests := []struct {
		name       string
		conn       *stub
		events     []exporter.ExportableEvent
		wantIs     []error
		wantText   string
		wantKinds  []string
		wantNotErr []error
	}{
		{
			name:      "begin refused",
			conn:      &stub{beginErr: refused},
			wantIs:    []error{postgresexporter.ErrWrite, store.ErrUnavailable},
			wantKinds: []string{kindBegin},
		},
		{
			name: "missing table", conn: &stub{execErr: map[string]error{insertStatement: replied("42P01")}},
			wantIs:    []error{postgresexporter.ErrWrite, postgresexporter.ErrMissingTables},
			wantKinds: []string{kindBegin, kindExec, kindRollback},
		},
		{
			name:       "a refused privilege keeps the code only",
			conn:       &stub{execErr: map[string]error{insertStatement: replied("42501")}},
			wantIs:     []error{postgresexporter.ErrWrite, store.ErrReplied},
			wantText:   "usage: store replied 42501",
			wantKinds:  []string{kindBegin, kindExec, kindRollback},
			wantNotErr: []error{store.ErrUnavailable},
		},
		{
			name:      "a code that is no SQLSTATE",
			conn:      &stub{execErr: map[string]error{insertStatement: replied("bad-code")}},
			wantIs:    []error{store.ErrUnexpectedReply},
			wantKinds: []string{kindBegin, kindExec, kindRollback},
		},
		{
			name:      "a code of the wrong length",
			conn:      &stub{execErr: map[string]error{insertStatement: replied("4250")}},
			wantIs:    []error{store.ErrUnexpectedReply},
			wantKinds: []string{kindBegin, kindExec, kindRollback},
		},
		{
			name: "a code in lower case", conn: &stub{execErr: map[string]error{insertStatement: replied("42p01")}},
			wantIs: []error{store.ErrUnexpectedReply}, wantKinds: []string{kindBegin, kindExec, kindRollback},
		},
		{
			name: "a broken connection in the second statement",
			conn: &stub{execErr: map[string]error{"_last": refused}}, wantIs: []error{store.ErrUnavailable},
			wantKinds: []string{kindBegin, kindExec, kindExec, kindRollback},
		},
		{
			name: "commit fails", conn: &stub{commitErr: replied("40001")},
			wantIs: []error{store.ErrReplied}, wantText: "usage: store replied 40001",
			wantKinds: []string{kindBegin, kindExec, kindExec, kindCommit, kindRollback},
		},
		{
			name: "the context ended", conn: &stub{execErr: map[string]error{insertStatement: context.Canceled}},
			wantIs: []error{context.Canceled}, wantNotErr: []error{store.ErrUnavailable},
			wantKinds: []string{kindBegin, kindExec, kindRollback},
		},
		{
			name: "a deadline", conn: &stub{beginErr: context.DeadlineExceeded},
			wantIs: []error{context.DeadlineExceeded}, wantKinds: []string{kindBegin},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			exp := newExporter(tt.conn, &dials, newClock(now()))
			err := exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})

			require.Error(t, err)

			for _, want := range tt.wantIs {
				require.ErrorIs(t, err, want)
			}

			for _, not := range tt.wantNotErr {
				require.NotErrorIs(t, err, not)
			}

			if tt.wantText != "" {
				assert.Contains(t, err.Error(), tt.wantText)
			}

			assert.NotContains(t, err.Error(), secret, "no text of the server or the driver reaches the error")
			assert.Equal(t, tt.wantKinds, tt.conn.kinds())
		})
	}
}

func TestExporter_Export_Setup(t *testing.T) {
	t.Parallel()

	longPrefix := strings.Repeat("x", 60)

	tests := []struct {
		wantErr error
		mutate  func(*postgresexporter.Exporter)
		name    string
		events  []exporter.ExportableEvent
	}{
		{
			name: "dial fails", mutate: func(e *postgresexporter.Exporter) {
				e.Dial = func() (postgresexporter.Querier, error) { return nil, errDial }
			},
			wantErr: store.ErrUnavailable,
		},
		{
			name:    "a prefix too long for the table names",
			mutate:  func(e *postgresexporter.Exporter) { e.TablePrefix = longPrefix },
			wantErr: postgresexporter.ErrInvalidTablePrefix,
		},
		{
			name:    "a NUL in the prefix",
			mutate:  func(e *postgresexporter.Exporter) { e.TablePrefix = "a\x00b" },
			wantErr: postgresexporter.ErrInvalidTablePrefix,
		},
		{
			name:    "an event that is not a usage record",
			events:  []exporter.ExportableEvent{new(exporter.FeatureEvent)},
			wantErr: usagefold.ErrUnsupportedEvent,
		},
		{
			name: "a record whose time cannot be read",
			events: []exporter.ExportableEvent{
				&exporter.UsageEvent{FlagSet: "a", Key: "f", Count: 1, LastUsed: "never",
					Kind:         "",
					WindowStart:  "",
					WindowEnd:    "",
					CreationDate: 0,
				},
			},
			wantErr: usagefold.ErrBadRecord,
		},
		{
			name: "after close", mutate: func(e *postgresexporter.Exporter) { require.NoError(t, e.Close()) },
			wantErr: postgresexporter.ErrClosed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			exp := newExporter(&stub{}, &dials, newClock(now()))

			if tt.mutate != nil {
				tt.mutate(exp)
			}

			events := tt.events
			if events == nil {
				events = []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}
			}

			err := exp.Export(t.Context(), events)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestExporter_Close(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	exp := newExporter(conn, &dials, newClock(now()))

	require.NoError(t, exp.Close(), "close before any client was made")
	assert.True(t, exp.IsBulk())

	exp = newExporter(conn, &dials, newClock(now()))
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}))
	require.NoError(t, exp.Close())
	require.NoError(t, exp.Close(), "a second close")

	assert.Equal(t, 1, strings.Count(strings.Join(conn.kinds(), " "), "close"), "the client is closed once")
}

func TestExporter_Export_DeleteOncePerHour(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	clock := newClock(now())
	exp := newExporter(conn, &dials, clock)
	events := func() []exporter.ExportableEvent {
		return []exporter.ExportableEvent{usageEvent("a", "f", 1, clock.Now().Add(-time.Second))}
	}

	deletes := func() []call {
		var out []call

		for _, c := range conn.statements() {
			if strings.HasPrefix(c.sql, "DELETE") {
				out = append(out, c)
			}
		}

		return out
	}

	steps := []struct {
		name        string
		advance     time.Duration
		wantDeletes int
	}{
		{name: "the first flush deletes", wantDeletes: 2},
		{name: "a minute later it does not", advance: time.Minute, wantDeletes: 2},
		{name: "just under the hour it does not", advance: 58*time.Minute + 59*time.Second, wantDeletes: 2},
		{name: "an hour after the first delete it does", advance: time.Second, wantDeletes: 4},
		{name: "and then waits an hour again", advance: 59 * time.Minute, wantDeletes: 4},
	}

	for _, step := range steps {
		clock.Advance(step.advance)
		require.NoError(t, exp.Export(t.Context(), events()), step.name)
		assert.Len(t, deletes(), step.wantDeletes, step.name)
	}

	last := deletes()[2:]
	assert.Equal(t, "DELETE FROM \"p_buckets\" WHERE expires_at < $1", last[0].sql)
	assert.Equal(t, "DELETE FROM \"p_last\" WHERE expires_at < $1", last[1].sql)
	assert.Equal(t, []any{now().Add(time.Hour)}, last[0].args, "the time is the clock of the exporter, as an argument")
	assert.Equal(t, last[0].args, last[1].args)
}

func TestExporter_Export_DeleteFailure(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	refusedErr := &net.OpError{Op: "dial", Err: errRefused}
	conn := &stub{execErr: map[string]error{"DELETE": refusedErr}}
	clock := newClock(now())
	exp := newExporter(conn, &dials, clock)

	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	flush := func() error {
		return exp.Export(ctx, []exporter.ExportableEvent{usageEvent("a", "f", 1, clock.Now().Add(-time.Second))})
	}

	require.NoError(t, flush(), "a failed delete never fails the flush: the counts are committed")
	require.NoError(t, flush(), "the next flush tries again, and the line is not repeated")

	failed := logs.FilterMessageSnippet("could not delete")
	require.Equal(t, 1, failed.Len())
	assert.Equal(t, map[string]any{"error": "postgres call: usage: store unavailable"}, attrs(failed.All()[0]))
	assert.Equal(t, "exporter", logs.All()[0].ContextMap()["component"])

	conn.mu.Lock()
	conn.execErr = nil
	conn.mu.Unlock()

	require.NoError(t, flush())
	require.NoError(t, flush())

	assert.Equal(t, 1, logs.FilterMessageSnippet("deletes the expired rows again").Len(), "logged when it ends")

	deletes := 0

	for _, c := range conn.statements() {
		if strings.HasPrefix(c.sql, "DELETE FROM \"p_buckets\"") {
			deletes++
		}
	}

	assert.Equal(t, 3, deletes, "two failed tries and one that worked, then the hour gate")
}

func attrs(e slogutil.Entry) map[string]any {
	out := e.ContextMap()
	delete(out, "component")

	return out
}

func TestExporter_Export_Concurrent(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	exp := newExporter(conn, &dials, newClock(now()))
	errs := make(chan error, 8)

	for range cap(errs) {
		go func() {
			errs <- exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})
		}()
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	for range cap(errs) {
		select {
		case err := <-errs:
			require.NoError(t, err)
		case <-ctx.Done():
			require.Fail(t, "the exports did not finish within 30 seconds")
		}
	}

	assert.Equal(t, int32(1), dials.Load(), "one client for every export")
}

func TestNewQuerier(t *testing.T) {
	t.Parallel()

	// a pool opens no connection until it is used; nothing listens on port 1, so the first use is refused
	pool, err := pgxpool.New(
		t.Context(),
		"postgres://u:"+testsecret.Decode("cA==")+"@127.0.0.1:1/conn?connect_timeout=2&sslmode=disable",
	)
	require.NoError(t, err)

	exp := &postgresexporter.Exporter{
		Dial: func() (postgresexporter.Querier, error) { return postgresexporter.NewQuerier(pool), nil },
		Now:  newClock(now()).Now,
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	err = exp.Export(ctx, []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})
	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.NotContains(t, err.Error(), "127.0.0.1")
	assert.NotContains(t, err.Error(), "5432")
	require.NoError(t, exp.Close(), "closing closes the pool")
}

// TestSchemaInGuide: the statements that the guide tells the operator to run are the ones the tests create the tables
// with.
func TestSchemaInGuide(t *testing.T) {
	t.Parallel()

	guide, err := os.ReadFile("../../docs/userguide/integrations/exporters/postgresql.md")
	require.NoError(t, err)

	ddl := fixture.ReadString(t, fixturesFS, "schema.sql")
	assert.Contains(t, string(guide), "```sql\n"+ddl+"```", "the guide shows the statements of schema.sql, unchanged")
}

func TestCheckTablePrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		prefix  string
	}{
		{name: "the default", prefix: ""},
		{name: "a name", prefix: "my_usage"},
		{name: "the longest that fits", prefix: strings.Repeat("x", 55)},
		{name: "one byte too long", prefix: strings.Repeat("x", 56), wantErr: postgresexporter.ErrInvalidTablePrefix},
		{name: "a NUL", prefix: "a\x00", wantErr: postgresexporter.ErrInvalidTablePrefix},
		{name: "not UTF-8", prefix: "a\xff", wantErr: postgresexporter.ErrInvalidTablePrefix},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := postgresexporter.CheckTablePrefix(tt.prefix)
			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// TestExporter_Export_ClockOfTheRepository: an exporter with no clock of its own reads clock.Now.
func TestExporter_Export_ClockOfTheRepository(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	exp := &postgresexporter.Exporter{Dial: dialTo(conn, &dials), HourlyRetention: time.Hour}

	require.NoError(
		t,
		exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, clocktest.Instant())}),
	)

	statements := conn.statements()
	require.Len(t, statements, 5, "two upserts, statement_timeout setting, and two deletes of the first flush")
	assert.Equal(t, []any{clocktest.Instant()}, statements[3].args)
}
