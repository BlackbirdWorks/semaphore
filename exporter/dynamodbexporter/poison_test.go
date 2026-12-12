package dynamodbexporter_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// A flag or flag set that DynamoDB cannot hold is left out, the others are written; the key and the set that DynamoDB
// can hold, however unusual, are written.
func TestExporter_Export_Poison(t *testing.T) {
	t.Parallel()

	used := now().Add(-time.Second)

	tests := []struct {
		used         time.Time
		name         string
		set          string
		flag         string
		wantSkipLogs int
		wantWritten  bool
	}{
		{name: "invalid UTF-8 in the key", set: "s", flag: "bad\xff", used: used, wantSkipLogs: 1},
		{name: "invalid UTF-8 in the flag set", set: "bad\xff", flag: "f", used: used, wantSkipLogs: 1},
		{name: "an empty key", set: "s", flag: "", used: used, wantSkipLogs: 1},
		{
			name:         "a key over the bound",
			set:          "s",
			flag:         strings.Repeat("k", dynamoschema.MaxFlagBytes+1),
			used:         used,
			wantSkipLogs: 1,
		},
		{
			name:         "a flag set whose escaped key is too long",
			set:          strings.Repeat("#", 1000),
			flag:         "f",
			used:         used,
			wantSkipLogs: 1,
		},
		{
			name:        "a key at the bound",
			set:         "s",
			flag:        strings.Repeat("k", dynamoschema.MaxFlagBytes),
			used:        used,
			wantWritten: true,
		},
		{name: "an empty flag set", set: "", flag: "f", used: used, wantWritten: true},
		{name: "separators and unicode", set: "s#%#t", flag: "$a.b#c-\u00e9-\u65e5\x00", used: used, wantWritten: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{}
			exp := newExporter(t, client)
			logger, logs := slogutil.NewObserver(-8)

			events := []exporter.ExportableEvent{
				usageEvent("ok", "good", 1, used),
				usageEvent(tt.set, tt.flag, 1, tt.used),
			}
			require.NoError(t, exp.Export(logctx.With(t.Context(), logger), events))

			want := 3 * 2
			if !tt.wantWritten {
				want = 3
			}

			assert.Equal(t, want, client.seen())
			assert.Equal(t, tt.wantSkipLogs, logs.FilterMessageSnippet("leaves out flags").Len())

			for _, entry := range logs.All() {
				assert.NotContains(t, entry.Message, "good")
			}
		})
	}
}

func TestExporter_Export_PoisonLogOnChange(t *testing.T) {
	t.Parallel()

	exp := newExporter(t, &fake{})
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Second)

	poisoned := []exporter.ExportableEvent{usageEvent("s", "good", 1, used), usageEvent("s", "bad\xff", 1, used)}
	clean := []exporter.ExportableEvent{usageEvent("s", "good", 1, used)}

	for _, batch := range [][]exporter.ExportableEvent{poisoned, poisoned, clean, clean, poisoned} {
		require.NoError(t, exp.Export(ctx, batch))
	}

	assert.Equal(t, 2, logs.FilterMessageSnippet("leaves out flags").Len(), "once for each start of the condition")
	assert.Equal(t, 1, logs.FilterMessageSnippet("no flags it must leave out again").Len(), "once when it ends")
}

func TestExporter_Export_OnlyPoisonWritesNothing(t *testing.T) {
	t.Parallel()

	client := &fake{}

	require.NoError(
		t,
		newExporter(t, client).Export(t.Context(), []exporter.ExportableEvent{usageEvent("s", "bad\xff", 1, now())}),
	)
	assert.Zero(t, client.seen())
}

// An exporter without its own clock reads the clock of the process (frozen by TestMain).
func TestExporter_Export_DefaultClock(t *testing.T) {
	t.Parallel()

	client := &fake{}
	exp := newExporter(t, client)
	exp.Now = nil

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("s", "f", 1, now())}))
	assert.Equal(t, 3, client.seen())
}
