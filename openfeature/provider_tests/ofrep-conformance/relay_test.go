package ofrepconformance_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	relayReadyTimeout = 15 * time.Second
	relayPollInterval = 20 * time.Millisecond
	roundsBuffer      = 16
)

func noEnv(string) (string, bool) { return "", false }

// startRelay starts an in-process Semaphore relay proxy from a bootstrap YAML file in
// openfeature/provider_tests/ and returns its loopback base URL.
func startRelay(t *testing.T, bootstrapFile string) string {
	t.Helper()

	return startRelayAt(t, filepath.Join("..", bootstrapFile), nil)
}

// startRelayWithAdminKey starts the relay of bootstrap-authenticated.yaml with an admin key added: an admin key
// authenticates on every endpoint and is then refused by the handlers that serve flag sets only.
func startRelayWithAdminKey(t *testing.T, adminKey string) string {
	t.Helper()

	const fileMode = 0o600

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap-authenticated.yaml"))
	require.NoError(t, err)

	cfgPath := filepath.Join(t.TempDir(), "bootstrap.yaml")
	require.NoError(t, os.WriteFile(cfgPath, append(raw, []byte("auth:\n  adminKeys: ["+adminKey+"]\n")...), fileMode))

	return startRelayAt(t, cfgPath, nil)
}

// startRelayWithEventStream starts the relay of bootstrap-authenticated.yaml that advertises a stream of flag changes.
func startRelayWithEventStream(t *testing.T, baseURL string, inactivityDelaySec int) string {
	t.Helper()

	return startRelayAt(t, filepath.Join("..", "bootstrap-authenticated.yaml"), func(cfg *bootstrap.Config) {
		cfg.Server.Streams.SSE = bootstrap.SSEStream{
			Enabled:            true,
			PublicURL:          baseURL,
			InactivityDelaySec: inactivityDelaySec,
		}
	})
}

func startRelayAt(t *testing.T, cfgPath string, mutate func(*bootstrap.Config)) string {
	t.Helper()

	load := bootstrap.LoadOptions{ReadFile: os.ReadFile, LookupEnv: noEnv}

	cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: cfgPath}, load)
	require.NoError(t, err)

	conn := cfg.Connections["control"]
	require.NotNil(t, conn.File)
	conn.File.Path = filepath.Join("..", "store")

	if mutate != nil {
		mutate(cfg)
	}

	return startRelayFromConfig(t, cfg, load, false, 1)
}

// startRelayWithFlags starts an in-process relay proxy serving the provided flags YAML document.
func startRelayWithFlags(t *testing.T, flagsYAML string) string {
	t.Helper()

	return startRelayWithFlagSet(t, flagsYAML, true)
}

// startRelayWithFlagSet starts a relay proxy serving the flags; without a key it serves them to requests that
// carry no key (a public flag set), otherwise only to the key authorized_token.
func startRelayWithFlagSet(t *testing.T, flagsYAML string, keyed bool) string {
	t.Helper()

	storeDir := writeTempFlagStore(t, flagsYAML, keyed)
	cfgPath := filepath.Join("..", "bootstrap.yaml")
	load := bootstrap.LoadOptions{ReadFile: os.ReadFile, LookupEnv: noEnv}

	cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: cfgPath}, load)
	require.NoError(t, err)

	conn := cfg.Connections["control"]
	require.NotNil(t, conn.File)
	conn.File.Path = storeDir

	return startRelayFromConfig(t, cfg, load, false, 1)
}

func writeTempFlagStore(t *testing.T, flagsYAML string, keyed bool) string {
	t.Helper()

	const (
		dirMode  = 0o750
		fileMode = 0o600
	)

	storeDir := t.TempDir()

	write := func(key, content string) {
		full := filepath.Join(storeDir, key)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), dirMode))
		require.NoError(t, os.WriteFile(full, []byte(content), fileMode))
	}

	flagSetFile := "name: integration\nflags:\n  - {key: flags/integration.yaml}\n"
	if keyed {
		flagSetFile += "apiKeys: [authorized_token]\n"
	} else {
		flagSetFile += "public: true\n"
	}

	write("flags/integration.yaml", flagsYAML)
	write("flagsets/integration.yaml", flagSetFile)

	return storeDir
}

// startRelayFromConfig starts the relay of the configuration and waits until it serves the first generation. The
// generation argument is the generation of the store the test publishes; the relay counts its own. With
// selfStream it advertises its own address as the flag change stream of the bulk evaluation.
func startRelayFromConfig(
	t *testing.T, cfg *bootstrap.Config, load bootstrap.LoadOptions, selfStream bool, _ int,
) string {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())

	var (
		streams            *corehttp.Streams
		core               *relaycore.Core
		server             api.Server
		listener           net.Listener
		loops              sync.WaitGroup
		serverOwnsListener bool
	)

	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), relayReadyTimeout)
		defer stopCancel()

		if streams != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = streams.Close(stopCtx)
		}

		if serverOwnsListener {
			server.Stop(stopCtx)
		} else if listener != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = listener.Close()
		}

		if core != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = core.Shutdown(stopCtx)
		}

		cancel()
		loops.Wait()
	})

	var err error

	listener, err = (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	tcpAddr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok, "expected *net.TCPAddr listener address")

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	streams = corehttp.NewStreams(ctx)
	rounds := make(chan flagruntime.RoundResult, roundsBuffer)

	core, err = relaycore.New(ctx, cfg, &relaycore.Deps{
		Registerer: metrics.Registry,
		Broadcast:  streams.Broadcast,
		Secrets:    load,
		Hooks: flagruntime.Hooks{AfterRound: func(res flagruntime.RoundResult) {
			select {
			case rounds <- res:
			default:
			}
		}},
	})
	require.NoError(t, err)

	settings, err := corehttp.SettingsFrom(cfg, "conformance-test")
	require.NoError(t, err)

	settings.Host = "127.0.0.1"
	settings.Port = tcpAddr.Port

	// the probes are served by the ops listener, on a port of its own
	opsListener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = opsListener.Close() })

	opsAddr, ok := opsListener.Addr().(*net.TCPAddr)
	require.True(t, ok, "expected *net.TCPAddr listener address")

	opsHost := "127.0.0.1"
	settings.MonitoringHost, settings.MonitoringPort = &opsHost, opsAddr.Port

	if selfStream {
		settings.OfrepEventStream, err = ofrep.NewEventStream(fmt.Sprintf("http://127.0.0.1:%d", tcpAddr.Port), 0)
		require.NoError(t, err)
	}

	logger := slogkit.NewDefault(slogkit.WithWriter(io.Discard)).Slog
	ready := corehttp.NewReadiness(core)

	server, err = corehttp.New(core, &corehttp.Config{
		Settings:  &settings,
		Logger:    logger,
		Streams:   streams,
		Metrics:   metrics,
		Readiness: ready,
	}, api.WithListener(listener), api.WithMonitoringListener(opsListener))
	require.NoError(t, err)

	serverOwnsListener = true

	//nolint:errcheck // core runs until test context cancels
	loops.Go(func() { _ = core.Run(ctx) })
	loops.Go(func() { server.StartWithContext(ctx) })

	waitGeneration(t, rounds, 1)

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", tcpAddr.Port)
	waitReadyz(t, fmt.Sprintf("http://127.0.0.1:%d", opsAddr.Port))

	return baseURL
}

func waitGeneration(t *testing.T, rounds <-chan flagruntime.RoundResult, generation uint64) {
	t.Helper()

	timer := time.NewTimer(relayReadyTimeout)
	defer timer.Stop()

	for {
		select {
		case res := <-rounds:
			// the first generation that the relay applies: the flag set files that the store holds at its start
			if res.Generation < generation {
				continue
			}

			require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, "relay rejected the flag store")

			return
		case <-timer.C:
			require.FailNow(t, "timed out waiting for the relay to apply its first generation")
		}
	}
}

func waitReadyz(t *testing.T, baseURL string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), relayReadyTimeout)
	defer cancel()

	client := testclient.New(t)
	client.Timeout = relayReadyTimeout

	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/readyz", http.NoBody)
		require.NoError(t, err)

		resp, err := client.Do(req)
		if err == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = resp.Body.Close()

			if resp.StatusCode == http.StatusOK && ctx.Err() == nil {
				return
			}
		}

		err = ctxwait.Sleep(ctx, relayPollInterval)
		if err != nil {
			require.FailNowf(
				t,
				"relay /readyz not ready",
				"did not become ready within %s: %v",
				relayReadyTimeout,
				err,
			)
		}
	}
}
