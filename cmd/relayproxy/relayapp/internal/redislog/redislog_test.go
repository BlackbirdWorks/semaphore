package redislog_test

import (
	"bytes"
	"log/slog"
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
