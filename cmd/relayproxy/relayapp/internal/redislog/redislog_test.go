package redislog_test

import (
	"bytes"
	"log/slog"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp/internal/redislog"
)

// A message of go-redis that quotes an address is logged without it, at debug level.
func TestLogger_Printf_DropsTheArguments(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))

	redislog.New(log).Printf(t.Context(), "redis: failed to dial: %s", "dial tcp 10.0.0.5:6379: i/o timeout")

	require.NotEmpty(t, out.String())
	assert.Contains(t, out.String(), `"level":"DEBUG"`)
	assert.Contains(t, out.String(), "redis: failed to dial: %s")
	assert.NotContains(t, out.String(), "10.0.0.5")
}

// At the default level nothing is written.
func TestLogger_Printf_QuietByDefault(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	log := slog.New(slog.NewJSONHandler(&out, nil))

	redislog.New(log).Printf(t.Context(), "redis: x %s", "10.0.0.5")

	assert.Empty(t, out.String())
}

// A format that is only verbs and separators holds nothing to log without its arguments: a fixed text is logged.
func TestLogger_Printf_WithholdsAFormatWithoutWords(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		format string
		want   string
	}{
		"bare string verb":      {format: "%s", want: "go-redis: message withheld"},
		"verbs and separators":  {format: "%s: %v (%d)", want: "go-redis: message withheld"},
		"flags and width":       {format: "%-10.3s|%[1]q", want: "go-redis: message withheld"},
		"empty":                 {format: "", want: "go-redis: message withheld"},
		"words after a verb":    {format: "%s refused", want: "%s refused"},
		"escaped percent only":  {format: "%%", want: "go-redis: message withheld"},
		"escaped percent words": {format: "100%% full", want: "100%% full"},
		"words only":            {format: "pool closed", want: "pool closed"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))

			redislog.New(log).Printf(t.Context(), tt.format, "dial tcp 10.0.0.5:6379")

			assert.Contains(t, out.String(), `"message":`+strconv.Quote(tt.want))
			assert.NotContains(t, out.String(), "10.0.0.5")
		})
	}
}
