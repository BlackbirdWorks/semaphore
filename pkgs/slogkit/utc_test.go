package slogkit_test

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

// The time of a record that the stock handlers print has no offset of the machine, whatever its zone.
func TestUTCTime(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		instant := time.Unix(1893499200, 0) // 2030-01-01T12:00:00Z, in the zone of the process

		for name, handler := range map[string]func(*bytes.Buffer) slog.Handler{
			"text": func(buf *bytes.Buffer) slog.Handler {
				return slog.NewTextHandler(buf, &slog.HandlerOptions{ReplaceAttr: slogkit.UTCTime})
			},
			"json": func(buf *bytes.Buffer) slog.Handler {
				return slog.NewJSONHandler(buf, &slog.HandlerOptions{ReplaceAttr: slogkit.UTCTime})
			},
		} {
			var buf bytes.Buffer

			record := slog.NewRecord(instant, slog.LevelInfo, "m", 0)
			require.NoError(t, handler(&buf).Handle(t.Context(), record), name)
			assert.Regexp(t, `2030-01-01T12:00:00(\.0+)?Z`, buf.String(), name)
		}
	})
}

func TestUTCTime_LeavesOtherAttributes(t *testing.T) {
	t.Parallel()

	grouped := slog.Time(slog.TimeKey, time.Unix(0, 0).In(time.FixedZone("x", 3600)))
	assert.Equal(t, grouped, slogkit.UTCTime([]string{"g"}, grouped))

	text := slog.String(slog.TimeKey, "x")
	assert.Equal(t, text, slogkit.UTCTime(nil, text))
}

// The logger of a command line tool prints the time of a record in UTC whatever the zone of the machine, and keeps the
// level it was given.
func TestNewTextLogger(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		var buf bytes.Buffer

		logger := slogkit.NewTextLogger(&buf, slog.LevelInfo)
		record := slog.NewRecord(time.Unix(1893499200, 0), slog.LevelInfo, "m", 0)

		require.NoError(t, logger.Handler().Handle(t.Context(), record))
		assert.Regexp(t, `^time=2030-01-01T12:00:00(\.0+)?Z level=INFO msg=m\n$`, buf.String())

		assert.False(t, logger.Enabled(t.Context(), slog.LevelDebug))
		assert.True(t, slogkit.NewTextLogger(&buf, slog.LevelDebug).Enabled(t.Context(), slog.LevelDebug))
	})
}
