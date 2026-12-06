package mongoexporter_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	invalidUTF8 = "bad\xff"
	withNUL     = "has\x00nul"
)

// A flag whose key is not UTF-8 would fail the whole bulk write: it is left out. A NUL byte, a dot, a dollar sign and
// non-ASCII text are values of a BSON string, and are written.
func TestExporter_Export_Poison(t *testing.T) {
	t.Parallel()

	used := now().Add(-time.Second)

	tests := []struct {
		name         string
		set          string
		flag         string
		wantWritten  bool
		wantSkipLogs int
	}{
		{name: "invalid UTF-8 in the key", set: "s", flag: invalidUTF8, wantSkipLogs: 1},
		{name: "invalid UTF-8 in the flag set", set: invalidUTF8, flag: "f", wantSkipLogs: 1},
		{name: "NUL in the key", set: "s", flag: withNUL, wantWritten: true},
		{name: "dot, dollar and unicode", set: "s.t", flag: "$a.b-é-\u65e5", wantWritten: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			exp := newExporter(conn, &dials, newClock(now()))
			logger, logs := slogutil.NewObserver(-8)

			events := []exporter.ExportableEvent{
				usageEvent("ok", "good", 1, used),
				usageEvent(tt.set, tt.flag, 1, used),
			}
			require.NoError(t, exp.Export(logctx.With(t.Context(), logger), events))

			want := 2
			if !tt.wantWritten {
				want = 1
			}

			bulks := conn.seen(kindBulk)
			require.Len(t, bulks, 2)
			assert.Len(t, bulks[0].writes, want, "last uses")
			assert.Len(t, bulks[1].writes, 2*want, "an hourly and a daily bucket for each flag")
			assert.Equal(t, tt.wantSkipLogs, logs.FilterMessageSnippet("leaves out flags").Len())
		})
	}
}

func TestExporter_Export_PoisonLogOnChange(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	exp := newExporter(&stub{}, &dials, newClock(now()))
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Second)

	poisoned := []exporter.ExportableEvent{usageEvent("s", "good", 1, used), usageEvent("s", invalidUTF8, 1, used)}
	clean := []exporter.ExportableEvent{usageEvent("s", "good", 1, used)}

	for _, batch := range [][]exporter.ExportableEvent{poisoned, poisoned, clean, clean, poisoned} {
		require.NoError(t, exp.Export(ctx, batch))
	}

	assert.Equal(t, 2, logs.FilterMessageSnippet("leaves out flags").Len(), "once for each start of the condition")
	assert.Equal(t, 1, logs.FilterMessageSnippet("no flags it must leave out again").Len(), "once when it ends")

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, "good")
		assert.NotContains(t, entry.Message, "\xff")
	}
}

func TestExporter_Export_OnlyPoisonWritesNothing(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	conn := &stub{}
	exp := newExporter(conn, &dials, newClock(now()))

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("s", invalidUTF8, 1, now())}))
	assert.Empty(t, conn.seen(kindBulk))
	assert.Empty(t, conn.seen(kindIndex))
}
