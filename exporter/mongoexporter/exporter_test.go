package mongoexporter_test

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

var (
	errDial = errors.New("dial refused 10.9.8.7 user root")
	errBoom = errors.New("boom")
)

func newExporter(s *stub, dials *atomic.Int32, clock *testClock) *mongoexporter.Exporter {
	return &mongoexporter.Exporter{
		Dial: dialTo(s, dials), Now: clock.Now, KeyPrefix: "p",
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}
}

func dupWrite(indexes ...int) error {
	exc := mongo.BulkWriteException{}
	for _, i := range indexes {
		exc.WriteErrors = append(exc.WriteErrors, mongo.BulkWriteError{
			Index: i, Code: 11000, Message: "E11000 duplicate key s: \"secret-flag\"",
		})
	}

	return exc
}

func TestExporter_Export_Operations(t *testing.T) {
	t.Parallel()

	last := now().Add(-30 * time.Second)

	tests := []struct {
		mutate   func(*mongoexporter.Exporter)
		name     string
		wantFile string
		events   []exporter.ExportableEvent
	}{
		{
			name: "both bucket kinds and the last use, in any order of arrival, keys with a dot and a dollar",
			events: []exporter.ExportableEvent{
				usageEvent("b", "g", 1, last), usageEvent("a", "f2.x", 2, last), usageEvent("a", "$f1", 3, last),
				usageEvent("a", "$f1", 4, last.Add(-time.Second)),
			},
			wantFile: "export_both.txt",
		},
		{
			name:     "hourly buckets off",
			mutate:   func(e *mongoexporter.Exporter) { e.HourlyRetention = 0 },
			events:   []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile: "export_daily_only.txt",
		},
		{
			name: "a last use retention of zero never expires and the default prefix is used",
			mutate: func(e *mongoexporter.Exporter) {
				e.LastUsedRetention = 0
				e.KeyPrefix = ""
			},
			events:   []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile: "export_never_expires.txt",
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

			require.NoError(t, exp.Export(t.Context(), tt.events))

			bulks := conn.seen(kindBulk)
			require.Len(t, bulks, 2, "one bulk write on each collection")

			for _, c := range bulks {
				assert.True(t, c.bounded, "the call is bounded by the timeout")
			}

			fixture.Assert(t, fixturesFS, tt.wantFile, render(bulks))
		})
	}
}

func TestExporter_Export_Indexes(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	clock := newClock(now())
	exp := newExporter(conn, &dials, clock)
	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

	require.NoError(t, exp.Export(t.Context(), events))
	require.NoError(t, exp.Export(t.Context(), events))

	idx := conn.seen(kindIndex)
	require.Len(t, idx, 4, "each helper index with its own command, once, not on every flush")

	for i, collection := range []string{collBucket, collBucket, collLast, collLast} {
		assert.Equal(t, collection, idx[i].collection)
		assert.Len(t, idx[i].indexes, 1, "one index to a command: a conflict loses no other")
	}

	for _, c := range idx {
		assert.True(t, c.bounded)
	}

	clock.Advance(time.Hour)
	require.NoError(t, exp.Export(t.Context(), events))
	assert.Len(t, conn.seen(kindIndex), 8, "checked again after an hour of the injected clock")

	conn.bulkErrs = []error{errBoom}

	require.Error(t, exp.Export(t.Context(), events))
	require.NoError(t, exp.Export(t.Context(), events))
	assert.Len(t, conn.seen(kindIndex), 12, "checked again after a failed flush: the collection may have been dropped")
}

func TestExporter_Export_IndexRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		indexErr  error
		wantErr   error
		name      string
		wantBulks int
		wantLogs  int
	}{
		{
			name:      "the server refuses: the operator made the indexes, the flush goes on",
			indexErr:  mongo.CommandError{Code: 13, Message: "not authorized on secret-db to execute createIndexes"},
			wantBulks: 2, wantLogs: 4,
		},
		{
			name: "no server: the flush fails before it writes", indexErr: errDial, wantErr: store.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{indexErr: tt.indexErr}
			clock := newClock(now())
			exp := newExporter(conn, &dials, clock)
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

			err := exp.Export(ctx, events)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, mongoexporter.ErrWrite)
				assert.NotContains(t, err.Error(), "10.9.8.7")
			} else {
				require.NoError(t, err)
				clock.Advance(time.Hour)
				require.NoError(t, exp.Export(ctx, events), "a second refusal logs nothing more")
			}

			assert.Len(t, conn.seen(kindBulk), tt.wantBulks*map[bool]int{true: 2, false: 1}[tt.wantErr == nil])
			assert.Equal(t, tt.wantLogs, logs.FilterMessageSnippet("could not create one of its indexes").Len(),
				"one line for each helper")

			for _, entry := range logs.All() {
				assert.NotContains(t, entry.Message, "secret-db")
				assert.NotContains(t, entry.Message, "p_buckets")
				assert.NotContains(t, entry.Message, "p_last")

				for _, v := range entry.ContextMap() {
					assert.NotContains(t, fmt.Sprint(v), "p_buckets")
					assert.NotContains(t, fmt.Sprint(v), "p_last")
				}
			}
		})
	}
}

// One refused helper does not keep the others from being made, is logged by its role when it starts and when it
// ends, and never stops a count from being written.
func TestExporter_Export_IndexConflictOneRole(t *testing.T) {
	t.Parallel()

	conflict := mongo.CommandError{Code: 85, Message: "index options conflict on secret-db.p_buckets"}

	var dials atomic.Int32

	conn := &stub{indexErrs: []error{nil, conflict}}
	clock := newClock(now())
	exp := newExporter(conn, &dials, clock)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

	require.NoError(t, exp.Export(ctx, events))
	assert.Len(t, conn.seen(kindIndex), 4, "the helpers after the conflicting one are still made")
	assert.Len(t, conn.seen(kindBulk), 2, "and the counts are written")

	refused := logs.FilterMessageSnippet("could not create one of its indexes")
	require.Equal(t, 1, refused.Len())
	assert.Equal(t, "buckets-expiry", refused.All()[0].ContextMap()["index"])

	clock.Advance(time.Hour)
	require.NoError(t, exp.Export(ctx, events))

	again := logs.FilterMessageSnippet("has an index again")
	require.Equal(t, 1, again.Len())
	assert.Equal(t, "buckets-expiry", again.All()[0].ContextMap()["index"])
}

func TestExporter_Export_DuplicateKeyRetry(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{
		usageEvent("a", "f1", 1, now().Add(-time.Second)), usageEvent("a", "f2", 1, now().Add(-time.Second)),
	}

	tests := []struct {
		name       string
		bulkErrs   []error
		wantErr    error
		wantCode   string
		wantSecond []int
		wantBulks  int
	}{
		{
			name:     "the failed operations only, once, and the flush succeeds",
			bulkErrs: []error{nil, dupWrite(1, 3)}, wantBulks: 3, wantSecond: []int{1, 3},
		},
		{
			name:     "a second duplicate key surfaces, with its code",
			bulkErrs: []error{nil, dupWrite(0), dupWrite(0)}, wantBulks: 3, wantSecond: []int{0},
			wantErr: store.ErrReplied, wantCode: "11000",
		},
		{
			name:      "another code is no retry (the first code is reported)",
			wantBulks: 2,
			wantErr:   store.ErrReplied,
			wantCode:  "11000",
			bulkErrs: []error{nil, mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{
				{Index: 0, Code: 11000}, {Index: 1, Code: 13},
			}}},
		},
		{
			name: "a write concern error is no retry", wantBulks: 2, wantErr: store.ErrReplied, wantCode: "64",
			bulkErrs: []error{nil, mongo.BulkWriteException{WriteConcernError: &mongo.WriteConcernError{Code: 64}}},
		},
		{
			name:     "a failure on the last uses is no retry and the buckets are not written",
			bulkErrs: []error{mongo.CommandError{Code: 13, Message: "not authorized on secret-db"}}, wantBulks: 1,
			wantErr: store.ErrReplied, wantCode: "13",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{bulkErrs: tt.bulkErrs}
			exp := newExporter(conn, &dials, newClock(now()))

			err := exp.Export(t.Context(), events)

			bulks := conn.seen(kindBulk)
			require.Len(t, bulks, tt.wantBulks)

			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, mongoexporter.ErrWrite)

				code, ok := store.ReplyCode(err)
				assert.True(t, ok)
				assert.Equal(t, tt.wantCode, code)
				assert.NotContains(t, err.Error(), "secret")
			}

			if tt.wantSecond != nil {
				retried := bulks[2]
				assert.Equal(t, collBucket, retried.collection)
				require.Len(t, retried.writes, len(tt.wantSecond))

				for i, at := range tt.wantSecond {
					assert.Same(t, bulks[1].writes[at], retried.writes[i], "the very operation that failed")
				}
			}
		})
	}
}

func TestExporter_Export_ErrorsHoldNothingOfTheServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err      error
		name     string
		wantIs   error
		wantCode string
	}{
		{name: "dial-like failure", err: errDial, wantIs: store.ErrUnavailable},
		{name: "command error", err: mongo.CommandError{Code: 13, Message: "secret-flag at 10.9.8.7"},
			wantIs: store.ErrReplied, wantCode: "13"},
		{
			name:   "reply without a code",
			err:    mongo.CommandError{Message: "secret-flag"},
			wantIs: store.ErrUnexpectedReply,
		},
		{name: "end of the context", err: context.DeadlineExceeded, wantIs: context.DeadlineExceeded},
		{name: "cancelled", err: context.Canceled, wantIs: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{bulkErrs: []error{tt.err}}
			exp := newExporter(conn, &dials, newClock(now()))

			err := exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "secret-flag", 1, now())})
			require.ErrorIs(t, err, tt.wantIs)
			require.ErrorIs(t, err, mongoexporter.ErrWrite)
			assert.NotContains(t, err.Error(), "secret")
			assert.NotContains(t, err.Error(), "10.9.8.7")

			code, ok := store.ReplyCode(err)
			assert.Equal(t, tt.wantCode != "", ok)
			assert.Equal(t, tt.wantCode, code)
		})
	}
}

func TestExporter_Export_Lifecycle(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

	t.Run("one client for every flush, closed once, exports after the close fail", func(t *testing.T) {
		t.Parallel()

		var dials atomic.Int32

		conn := &stub{}
		exp := newExporter(conn, &dials, newClock(now()))

		require.True(t, exp.IsBulk())
		require.NoError(t, exp.Export(t.Context(), events))
		require.NoError(t, exp.Export(t.Context(), events))
		require.NoError(t, exp.Close())
		require.NoError(t, exp.Close())
		require.ErrorIs(t, exp.Export(t.Context(), events), mongoexporter.ErrClosed)

		assert.Equal(t, int32(1), dials.Load())
		assert.Len(t, conn.seen(kindClose), 1)
	})

	t.Run("a close before the first flush has no client to close", func(t *testing.T) {
		t.Parallel()

		var dials atomic.Int32

		exp := newExporter(&stub{}, &dials, newClock(now()))

		require.NoError(t, exp.Close())
		assert.Zero(t, dials.Load())
	})

	t.Run("a failed dial holds no address and is tried again", func(t *testing.T) {
		t.Parallel()

		var dials atomic.Int32

		exp := newExporter(&stub{}, &dials, newClock(now()))
		exp.Dial = func() (mongoexporter.Database, error) {
			dials.Add(1)

			return nil, errDial
		}

		err := exp.Export(t.Context(), events)
		require.ErrorIs(t, err, store.ErrUnavailable)
		assert.NotContains(t, err.Error(), "10.9.8.7")
		require.Error(t, exp.Export(t.Context(), events))
		assert.Equal(t, int32(2), dials.Load())
	})

	t.Run("nothing to write dials nothing", func(t *testing.T) {
		t.Parallel()

		var dials atomic.Int32

		exp := newExporter(&stub{}, &dials, newClock(now()))

		require.NoError(t, exp.Export(t.Context(), nil))
		assert.Zero(t, dials.Load())
	})

	t.Run("an event that is no usage record is refused", func(t *testing.T) {
		t.Parallel()

		var dials atomic.Int32

		exp := newExporter(&stub{}, &dials, newClock(now()))

		err := exp.Export(t.Context(), []exporter.ExportableEvent{new(exporter.FeatureEvent)})
		require.ErrorIs(t, err, usagefold.ErrUnsupportedEvent)
	})
}

func TestExporter_Export_KeyPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		wantOK bool
	}{
		{name: "default", prefix: "", wantOK: true},
		{name: "letters digits underscore", prefix: "Usage_1", wantOK: true},
		{name: "longest", prefix: string(make([]byte, 0)) + repeat('a', mongoexporter.MaxKeyPrefix), wantOK: true},
		{name: "too long", prefix: repeat('a', mongoexporter.MaxKeyPrefix+1)},
		{name: "a dot", prefix: "a.b"},
		{name: "a dollar", prefix: "a$b"},
		{name: "a colon", prefix: "semaphore:usage"},
		{name: "unicode", prefix: "usagé"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := mongoexporter.CheckKeyPrefix(tt.prefix)

			var dials atomic.Int32

			exp := newExporter(&stub{}, &dials, newClock(now()))
			exp.KeyPrefix = tt.prefix
			exportErr := exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())})

			if tt.wantOK {
				require.NoError(t, err)
				require.NoError(t, exportErr)

				return
			}

			require.ErrorIs(t, err, mongoexporter.ErrInvalidKeyPrefix)
			require.ErrorIs(t, exportErr, mongoexporter.ErrInvalidKeyPrefix)
			assert.Zero(t, dials.Load())
		})
	}
}

func repeat(b byte, n int) string {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}

	return string(out)
}
