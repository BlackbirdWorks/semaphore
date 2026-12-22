package postgresexporter_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	poisonNUL     = "a\x00b"
	poisonUTF8    = "a\xffb"
	poisonSetName = "bad\xc3set"
)

var errBadURI = errors.New("cannot parse")

// A flag key or flag set that PostgreSQL text cannot hold is left out of both statements; the rest of the flush is
// written, in order.
func TestExporter_Export_PoisonRecords(t *testing.T) {
	t.Parallel()

	used := now().Add(-time.Second)

	tests := []struct {
		name          string
		events        []exporter.ExportableEvent
		wantSets      []string
		wantFlags     []string
		wantSkipped   int
		wantNoUpserts bool
	}{
		{
			name: "NUL and invalid UTF-8 between good keys",
			events: []exporter.ExportableEvent{
				usageEvent("s", "good", 1, used), usageEvent("s", poisonNUL, 1, used), usageEvent("s", "zed", 1, used),
				usageEvent("s", poisonUTF8, 1, used),
			},
			wantSets: []string{"s", "s"}, wantFlags: []string{"good", "zed"}, wantSkipped: 2,
		},
		{
			name: "a poison flag set takes its flags with it",
			events: []exporter.ExportableEvent{
				usageEvent(
					"a",
					"f",
					1,
					used,
				),
				usageEvent(poisonSetName, "f", 1, used),
				usageEvent(poisonSetName, "g", 1, used),
			},
			wantSets: []string{"a"}, wantFlags: []string{"f"}, wantSkipped: 2,
		},
		{
			name: "a key over the bound of the index entry, and one at the bound",
			events: []exporter.ExportableEvent{
				usageEvent(
					"s",
					strings.Repeat("k", 1025),
					1,
					used,
				),
				usageEvent("s", strings.Repeat("k", 1024), 1, used),
			},
			wantSets: []string{"s"}, wantFlags: []string{strings.Repeat("k", 1024)}, wantSkipped: 1,
		},
		{
			name: "a flag set name over the bound takes its flags with it",
			events: []exporter.ExportableEvent{
				usageEvent("a", "f", 1, used), usageEvent(strings.Repeat("s", 1025), "f", 1, used),
			},
			wantSets: []string{"a"}, wantFlags: []string{"f"}, wantSkipped: 1,
		},
		{
			name:        "only poison",
			events:      []exporter.ExportableEvent{usageEvent("s", poisonNUL, 1, used)},
			wantSkipped: 1, wantNoUpserts: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			exp := newExporter(conn, &dials, newClock(now()))

			logger, logs := slogutil.NewObserver(-8)
			require.NoError(t, exp.Export(logctx.With(t.Context(), logger), tt.events))

			var upserts []call

			for _, c := range conn.statements() {
				if len(c.args) > 1 {
					upserts = append(upserts, c)
				}
			}

			if tt.wantNoUpserts {
				assert.Empty(t, upserts, "nothing is left to write")
			} else {
				require.Len(t, upserts, 2)

				// the last use table: flag set and flag arrays hold the good rows only, in order
				assert.Equal(t, tt.wantSets, upserts[1].args[0])
				assert.Equal(t, tt.wantFlags, upserts[1].args[1])

				// the buckets table: every row is of a good flag, hour and day
				bucketFlags, ok := upserts[0].args[3].([]string)
				require.True(t, ok)
				assert.Len(t, bucketFlags, 2*len(tt.wantFlags))

				for _, flag := range bucketFlags {
					assert.Contains(t, tt.wantFlags, flag)
				}
			}

			skipped := logs.FilterMessageSnippet("leaves out flags")
			require.Equal(t, 1, skipped.Len())
			assert.Equal(t, map[string]any{"flags": int64(tt.wantSkipped)}, attrs(skipped.All()[0]))
		})
	}
}

// The skip is logged when it starts and when it ends, not on every flush, and no key text reaches the log.
func TestExporter_Export_PoisonLogOnChange(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	clock := newClock(now())
	exp := newExporter(conn, &dials, clock)

	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Second)

	poisoned := []exporter.ExportableEvent{usageEvent("s", "good", 1, used), usageEvent("s", poisonNUL, 1, used)}
	clean := []exporter.ExportableEvent{usageEvent("s", "good", 1, used)}

	for _, batch := range [][]exporter.ExportableEvent{poisoned, poisoned, clean, clean, poisoned} {
		require.NoError(t, exp.Export(ctx, batch))
	}

	assert.Equal(t, 2, logs.FilterMessageSnippet("leaves out flags").Len(), "once for each start of the condition")
	assert.Equal(t, 1, logs.FilterMessageSnippet("no flags it must leave out again").Len(), "once when it ends")

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, "good")
		assert.NotContains(t, entry.Message, "\x00")
		assert.NotContains(t, entry.Message, "\xff")
	}
}

// The transaction is rolled back once on every exit that is not a commit, on a context of its own, and never after a
// commit.
func TestExporter_Export_Rollback(t *testing.T) {
	t.Parallel()

	tests := []struct {
		conn         *stub
		name         string
		wantRollback int
		cancelled    bool
		wantPanic    bool
		wantFresh    bool
	}{
		{
			name:         "failing statement",
			conn:         &stub{execErr: map[string]error{insertStatement: errRefused}},
			wantRollback: 1,
		},
		{
			name: "cancelled context", conn: &stub{execErr: map[string]error{insertStatement: context.Canceled}},
			cancelled: true, wantRollback: 1, wantFresh: true,
		},
		{name: "panic in a statement", conn: &stub{panicOn: insertStatement}, wantPanic: true, wantRollback: 1},
		{name: "failing commit", conn: &stub{commitErr: errRefused}, wantRollback: 1},
		{name: "successful commit", conn: &stub{}, wantRollback: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			exp := newExporter(tt.conn, &dials, newClock(now()))
			events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				// the flush context ends while the statement runs
				tt.conn.beforeExec = cancel
			}

			if tt.wantPanic {
				//nolint:errcheck // call is asserted for panic behavior, not return error
				assert.Panics(t, func() { _ = exp.Export(ctx, events) })
			} else {
				//nolint:errcheck // error ignored; test checks state or metrics
				_ = exp.Export(ctx, events)
			}

			var rollbacks []call

			for _, c := range tt.conn.seen() {
				if c.kind == kindRollback {
					rollbacks = append(rollbacks, c)
				}
			}

			require.Len(t, rollbacks, tt.wantRollback)

			if tt.wantFresh {
				require.NoError(t, rollbacks[0].ctxErr, "the rollback does not run on the done context")
				assert.True(t, rollbacks[0].bounded, "and it is bounded")
			}
		})
	}
}

// Every database call of a flush and of the delete runs on a context with a deadline, and the end of the flush at
// shutdown is no failure of the delete.
func TestExporter_Export_Bounds(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	exp := newExporter(conn, &dials, newClock(now()))
	exp.Timeout = time.Minute

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}))

	begins := 0

	for _, c := range conn.seen() {
		if c.kind == kindBegin {
			begins++

			assert.True(t, c.bounded, "the context of a flush has a deadline")
		}
	}

	assert.Equal(t, 2, begins, "the flush and the delete")
}

func TestExporter_Export_DeleteAtShutdown(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	conn := &stub{afterCommit: cancel}

	var dials atomic.Int32

	exp := newExporter(conn, &dials, newClock(now()))

	logger, logs := slogutil.NewObserver(-8)
	require.NoError(t, exp.Export(logctx.With(ctx, logger), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}))

	assert.Zero(t, logs.FilterMessageSnippet("could not delete").Len(), "the end of a context is no store failure")
}

// The error of a dial that quotes the connection string reaches no caller and no log with it.
func TestExporter_Export_DialErrorIsReduced(t *testing.T) {
	t.Parallel()

	const host = "db.marker-host.invalid"

	password := testsecret.Decode("bWFya2VyLXBhc3N3b3JkLTk=")

	var dials atomic.Int32

	exp := &postgresexporter.Exporter{
		Dial: func() (postgresexporter.Querier, error) {
			dials.Add(1)

			return nil, fmt.Errorf("%w postgres://user:%s@%s/db", errBadURI, password, host)
		},
		Now: now,
	}

	logger, logs := slogutil.NewObserver(-8)
	err := exp.Export(logctx.With(t.Context(), logger), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())})

	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.NotContains(t, err.Error(), host)
	assert.NotContains(t, err.Error(), password)

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, host)
		assert.NotContains(t, entry.Message, password)
	}

	assert.EqualValues(t, 1, dials.Load())
}

// PruneTimeout bounds each expiry delete transaction with its own context deadline and a local PostgreSQL
// statement_timeout, defaulting to the smaller of 10 seconds and Timeout.
func TestExporter_Export_PruneTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantSetting   string
		timeout       time.Duration
		pruneTimeout  time.Duration
		wantMaxWindow time.Duration
		wantWarnCount int
		hangDelete    bool
	}{
		{
			name:          "explicit PruneTimeout overrides Timeout and sets statement_timeout",
			timeout:       time.Minute,
			pruneTimeout:  250 * time.Millisecond,
			wantSetting:   "250",
			wantMaxWindow: time.Second,
		},
		{
			name:          "zero PruneTimeout uses 10s cap when Timeout is larger",
			timeout:       time.Minute,
			wantSetting:   "10000",
			wantMaxWindow: 15 * time.Second,
		},
		{
			name:          "zero PruneTimeout inherits smaller Timeout",
			timeout:       2 * time.Second,
			wantSetting:   "2000",
			wantMaxWindow: 5 * time.Second,
		},
		{
			name:          "hanging DELETE stops at PruneTimeout, warns once, and retries next flush",
			timeout:       5 * time.Second,
			pruneTimeout:  40 * time.Millisecond,
			wantSetting:   "40",
			wantMaxWindow: time.Second,
			hangDelete:    true,
			wantWarnCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			if tt.hangDelete {
				conn.execWait = map[string]bool{"DELETE": true}
			}

			exp := newExporter(conn, &dials, newClock(now()))
			exp.Timeout = tt.timeout
			exp.PruneTimeout = tt.pruneTimeout

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			before := time.Now()

			require.NoError(t, exp.Export(ctx, events))

			var (
				setArgs     [][]any
				pruneBegins []call
			)

			seen := conn.seen()
			for idx, seenCall := range seen {
				if seenCall.kind == kindExec && strings.Contains(seenCall.sql, "set_config('statement_timeout'") {
					setArgs = append(setArgs, seenCall.args)
				}

				if seenCall.kind == kindBegin && idx > 0 {
					pruneBegins = append(pruneBegins, seenCall)
				}
			}

			require.NotEmpty(t, setArgs)
			assert.Equal(t, []any{tt.wantSetting}, setArgs[0])
			require.NotEmpty(t, pruneBegins)

			pruneTx := pruneBegins[len(pruneBegins)-1]
			assert.True(t, pruneTx.bounded)
			assert.LessOrEqual(t, pruneTx.deadline.Sub(before), tt.wantMaxWindow)
			assert.Equal(t, tt.wantWarnCount, logs.FilterMessageSnippet("could not delete").Len())

			if !tt.hangDelete {
				return
			}

			conn.mu.Lock()
			conn.execWait = nil
			conn.mu.Unlock()

			// Because the previous prune failed, lastPrune stays unset and the next flush retries immediately.
			require.NoError(t, exp.Export(ctx, events))
			assert.Equal(t, 1, logs.FilterMessageSnippet("deletes the expired rows again").Len())
		})
	}
}

// A rollback that fails is logged once, the closed transaction of a pool that already discarded it is not.
func TestExporter_Export_RollbackFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		rollbackErr error
		name        string
		wantLogged  int
	}{
		{name: "failing rollback", rollbackErr: errRefused, wantLogged: 1},
		{name: "closed transaction", rollbackErr: pgx.ErrTxClosed, wantLogged: 0},
		{name: "rollback done", rollbackErr: nil, wantLogged: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{execErr: map[string]error{insertStatement: errRefused}, rollbackErr: tt.rollbackErr}
			exp := newExporter(conn, &dials, newClock(now()))
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)

			//nolint:errcheck // error ignored; test checks state or metrics
			_ = exp.Export(ctx, []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})

			assert.Equal(t, tt.wantLogged, logs.FilterMessageSnippet("rollback of the failed transaction").Len())
		})
	}
}
