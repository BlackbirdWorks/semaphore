package mongoexporter_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

func writeErrs(codes map[int]int) error {
	exc := mongo.BulkWriteException{}

	for index := range 8 {
		code, ok := codes[index]
		if !ok {
			continue
		}

		exc.WriteErrors = append(exc.WriteErrors, mongo.BulkWriteError{
			Index: index, Code: code, Message: "refused secret-flag",
		})
	}

	return exc
}

// An operation that the server refuses for good is dropped and counted, and the flush reports success for the rest, so
// that the manager does not send the applied operations again. Anything the exporter cannot attribute to single
// operations fails the flush.
func TestExporter_Export_DropsWhatTheServerRefusesForGood(t *testing.T) {
	t.Parallel()

	// three flags: the bucket operations are 0-2 (hour) and 3-5 (day), the last uses 0-2
	events := []exporter.ExportableEvent{
		usageEvent("a", "secret-flag-1", 1, now().Add(-time.Second)),
		usageEvent("a", "secret-flag-2", 1, now().Add(-time.Second)),
		usageEvent("a", "secret-flag-3", 1, now().Add(-time.Second)),
	}

	tests := []struct {
		wantErr      error
		name         string
		wantCode     string
		bulkErrs     []error
		wantRetried  []int
		wantBulks    int
		wantDropped  int
		wantDropCode int64
	}{
		{
			name:      "one permanent refusal: the others stay applied, success",
			bulkErrs:  []error{nil, writeErrs(map[int]int{1: 121})},
			wantBulks: 2, wantDropped: 1, wantDropCode: 121,
		},
		{
			name:      "a duplicate and permanent refusals: only the duplicate runs again",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 11000, 4: 121, 5: 10334})},
			wantBulks: 3, wantRetried: []int{0}, wantDropped: 2, wantDropCode: 121,
		},
		{
			name:      "a permanent refusal of a last use",
			bulkErrs:  []error{writeErrs(map[int]int{2: 121})},
			wantBulks: 2, wantDropped: 1, wantDropCode: 121,
		},
		{
			name:      "a count that cannot take the increment",
			bulkErrs:  []error{nil, writeErrs(map[int]int{3: 14, 4: 2})},
			wantBulks: 2, wantDropped: 2, wantDropCode: 14,
		},
		{
			name:     "no answer of the server mid-bulk: the flush fails, nothing is dropped",
			bulkErrs: []error{nil, errDial}, wantBulks: 2, wantErr: store.ErrUnavailable,
		},
		{
			name:     "a write error of a code that is not known to be permanent fails the flush, nothing is dropped",
			bulkErrs: []error{nil, writeErrs(map[int]int{1: 121, 2: 13})}, wantBulks: 2,
			wantErr: store.ErrReplied, wantCode: "121",
		},
		{
			name: "a write concern error fails the flush",
			bulkErrs: []error{nil, mongo.BulkWriteException{
				WriteConcernError: &mongo.WriteConcernError{Code: 64},
				WriteErrors:       []mongo.BulkWriteError{{Index: 1, Code: 121}},
			}},
			wantBulks: 2, wantErr: store.ErrReplied, wantCode: "121",
		},
		{
			name:      "a second duplicate key after a drop fails the flush",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 11000, 1: 121}), writeErrs(map[int]int{0: 11000})},
			wantBulks: 3, wantRetried: []int{0}, wantDropped: 1, wantDropCode: 121,
			wantErr: store.ErrReplied, wantCode: "11000",
		},
		{
			name:      "every bucket operation refused for good: the flush fails with the code, all are counted",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 121, 1: 121, 2: 121, 3: 10334, 4: 121, 5: 121})},
			wantBulks: 2, wantDropped: 6, wantDropCode: 121, wantErr: store.ErrReplied, wantCode: "121",
		},
		{
			name:      "every last use refused for good: the flush fails and the buckets are not written",
			bulkErrs:  []error{writeErrs(map[int]int{0: 14, 1: 14, 2: 2})},
			wantBulks: 1, wantDropped: 3, wantDropCode: 14, wantErr: store.ErrReplied, wantCode: "14",
		},
		{
			name:      "all but one refused for good: the flush succeeds",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 121, 1: 121, 2: 121, 3: 121, 4: 121})},
			wantBulks: 2, wantDropped: 5, wantDropCode: 121,
		},
		{
			name:      "a duplicate that is refused for good on its repeat: the flush succeeds",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 11000, 1: 121}), writeErrs(map[int]int{0: 121})},
			wantBulks: 3, wantRetried: []int{0}, wantDropped: 2, wantDropCode: 121,
		},
		{
			name:      "the repeat of a duplicate fails on the network",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 11000}), errDial},
			wantBulks: 3, wantRetried: []int{0}, wantErr: store.ErrUnavailable,
		},
		{
			name:      "the repeat of a duplicate gets a write error of another code",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 11000}), writeErrs(map[int]int{0: 13})},
			wantBulks: 3, wantRetried: []int{0}, wantErr: store.ErrReplied, wantCode: "13",
		},
		{
			name:      "the repeat of a duplicate is a bulk of only duplicates that succeeds",
			bulkErrs:  []error{nil, writeErrs(map[int]int{0: 11000, 1: 11000, 2: 11000}), nil},
			wantBulks: 3, wantRetried: []int{0, 1, 2},
		},
		{
			name:      "an index out of range is no attribution",
			bulkErrs:  []error{nil, writeErrs(map[int]int{7: 121})},
			wantBulks: 2, wantErr: store.ErrReplied, wantCode: "121",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{bulkErrs: tt.bulkErrs}
			exp := newExporter(conn, &dials, newClock(now()))
			logger, logs := slogutil.NewObserver(-8)

			err := exp.Export(logctx.With(t.Context(), logger), events)

			bulks := conn.seen(kindBulk)
			require.Len(t, bulks, tt.wantBulks)

			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)

				code, ok := store.ReplyCode(err)
				assert.Equal(t, tt.wantCode != "", ok)
				assert.Equal(t, tt.wantCode, code)
			}

			for i, at := range tt.wantRetried {
				require.Len(t, bulks[2].writes, len(tt.wantRetried))
				assert.Same(t, bulks[1].writes[at], bulks[2].writes[i], "the very operation that failed")
			}

			dropLogs := logs.FilterMessageSnippet("drops counts")
			if tt.wantDropped == 0 {
				assert.Zero(t, dropLogs.Len())

				return
			}

			require.Equal(t, 1, dropLogs.Len())

			entry := dropLogs.All()[0]
			assert.Equal(t, int64(tt.wantDropped), entry.ContextMap()["operations"])
			assert.Equal(t, tt.wantDropCode, entry.ContextMap()["code"])
			assert.NotContains(t, entry.Message, "secret")

			for _, v := range entry.ContextMap() {
				assert.NotContains(t, fmt.Sprint(v), "secret")
			}
		})
	}
}

// A bulk of one operation that the server refuses for good fails the flush (it is "all refused"): the known bad shapes
// are left out before, so the cause is unknown, and the retry of the manager is the honest answer.
func TestExporter_Export_SingleOperationRefusedFailsTheFlush(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{bulkErrs: []error{writeErrs(map[int]int{0: 121})}}
	exp := newExporter(conn, &dials, newClock(now()))
	logger, logs := slogutil.NewObserver(-8)

	err := exp.Export(logctx.With(t.Context(), logger), []exporter.ExportableEvent{
		usageEvent("a", "f", 1, now().Add(-time.Second)),
	})

	require.ErrorIs(t, err, store.ErrReplied)
	require.ErrorIs(t, err, mongoexporter.ErrWrite)

	code, ok := store.ReplyCode(err)
	assert.True(t, ok)
	assert.Equal(t, "121", code)
	require.Len(t, conn.seen(kindBulk), 1, "the one last use; the buckets are not written")
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts that").Len())
}

// The drop is logged when it starts, when its code changes and when it stops, not on every flush.
func TestExporter_Export_DropLogsOnChange(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{bulkErrs: []error{
		nil, writeErrs(map[int]int{0: 121}), nil, writeErrs(map[int]int{0: 121}), nil, writeErrs(map[int]int{1: 10334}),
		nil, nil,
	}}
	exp := newExporter(conn, &dials, newClock(now()))
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}

	for range 5 {
		require.NoError(t, exp.Export(ctx, events))
	}

	drops := logs.FilterMessageSnippet("drops counts that")
	require.Equal(t, 2, drops.Len(), "121 starts it, 10334 changes it")
	assert.Equal(t, int64(1), drops.All()[0].ContextMap()["total"])
	assert.Equal(t, int64(3), drops.All()[1].ContextMap()["total"], "the count since the start, not of the flush")
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops no counts again").Len())
}

// A server that cannot be selected is unavailable, whichever of the driver's timeout or the context ended it; the end
// of the caller's own context is still the caller's.
func TestExporter_Export_ServerSelection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err    error
		wantIs error
		name   string
	}{
		{
			name:   "selection timeout",
			err:    topology.ServerSelectionError{Wrapped: context.DeadlineExceeded},
			wantIs: store.ErrUnavailable,
		},
		{
			name:   "selection with no server",
			err:    topology.ServerSelectionError{},
			wantIs: store.ErrUnavailable,
		},
		{
			name:   "selection cut by the cancelled caller",
			err:    topology.ServerSelectionError{Wrapped: context.Canceled},
			wantIs: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{bulkErrs: []error{tt.err}}
			exp := newExporter(conn, &dials, newClock(now()))

			err := exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())})
			require.ErrorIs(t, err, tt.wantIs)

			if errors.Is(tt.wantIs, store.ErrUnavailable) {
				require.NotErrorIs(t, err, context.DeadlineExceeded)
			}
		})
	}
}

// A flag set or key above the bound is left out like one BSON cannot hold, and the rest is written.
func TestExporter_Export_TooLongNameIsLeftOut(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		set      string
		flag     string
		wantOps  int
		wantSkip int
	}{
		{name: "at the bound", set: "s", flag: strings.Repeat("k", 1024), wantOps: 2},
		{name: "key above the bound", set: "s", flag: strings.Repeat("k", 1025), wantSkip: 1},
		{name: "flag set above the bound", set: strings.Repeat("s", 1025), flag: "f", wantSkip: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			exp := newExporter(conn, &dials, newClock(now()))
			logger, logs := slogutil.NewObserver(-8)
			used := now().Add(-time.Second)

			events := []exporter.ExportableEvent{
				usageEvent("ok", "good", 1, used),
				usageEvent(tt.set, tt.flag, 1, used),
			}
			require.NoError(t, exp.Export(logctx.With(t.Context(), logger), events))

			buckets := 0

			for _, c := range conn.seen(kindBulk) {
				if c.collection == collBucket {
					buckets = len(c.writes)
				}
			}

			assert.Equal(t, 2+tt.wantOps, buckets)
			assert.Equal(t, tt.wantSkip, logs.FilterMessageSnippet("leaves out flags").Len())
		})
	}
}
