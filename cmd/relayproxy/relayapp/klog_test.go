package relayapp_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp/internal/redislog"
)

// The logger of the relay goes once to the hook that routes the logs of a library (the process sets klog there); a
// test leaves the hook nil and changes no global. [relayapp.WithKlog] sets the hook.
func TestMain_RouteLibraryLogs(t *testing.T) {
	t.Parallel()

	var routed []*slog.Logger

	hook := func(opts *relayapp.Options) {
		opts.RouteLibraryLogs = func(logger *slog.Logger) { routed = append(routed, logger) }
	}

	var stdout, stderr bytes.Buffer

	code := relayapp.Main(t.Context(), []string{"--version"}, &stdout, &stderr, noEnv, relayapp.Build{}, hook)
	require.Zero(t, code)

	require.Len(t, routed, 1, "once, as soon as the logger is built")
	assert.NotNil(t, routed[0])
}

func TestWithKlog(t *testing.T) {
	t.Parallel()

	var opts relayapp.Options

	relayapp.WithKlog()(&opts)

	assert.NotNil(t, opts.RouteLibraryLogs, "the process routes klog into the logger of the relay")
}

func TestWithRedisLog(t *testing.T) {
	t.Parallel()

	var opts relayapp.Options

	relayapp.WithRedisLog()(&opts)

	assert.NotNil(t, opts.RouteLibraryLogs, "the process routes the log of go-redis into the logger of the relay")
}

// The option hands the setter a logger that writes to the logger of the relay, after the hook that was already set; the
// test's setter keeps go-redis's global untouched.
func TestWithRedisLogSetter(t *testing.T) {
	t.Parallel()

	var (
		out    bytes.Buffer
		order  []string
		setTo  []redislog.Logger
		opts   relayapp.Options
		logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	)

	opts.RouteLibraryLogs = func(*slog.Logger) { order = append(order, "previous") }

	relayapp.WithRedisLogSetter(func(l redislog.Logger) {
		order = append(order, "redis")
		setTo = append(setTo, l)
	})(&opts)

	opts.RouteLibraryLogs(logger)

	assert.Equal(t, []string{"previous", "redis"}, order)
	require.Len(t, setTo, 1)

	setTo[0].Printf(t.Context(), "redis: pool timeout %s", "10.0.0.5:6379")
	assert.Contains(t, out.String(), "redis: pool timeout %s")
	assert.NotContains(t, out.String(), "10.0.0.5")
}
