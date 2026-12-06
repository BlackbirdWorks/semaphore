package relayapp_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp"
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
