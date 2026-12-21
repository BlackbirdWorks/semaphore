package integrationtests_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ofrepAPIKey       = "authorized_token"
	ofrepReadyTimeout = 20 * time.Second
	ofrepReadyTick    = 50 * time.Millisecond
	ofrepStopTimeout  = 10 * time.Second
	ofrepStartTries   = 3
	ofrepDirMode      = 0o750
	ofrepFileMode     = 0o600
)

type ofrepRelayExitError struct{ output string }

// ofrepLog is the output of the relay process: written by the process copy goroutines, read by the test.
type ofrepLog struct {
	text strings.Builder
	mu   sync.Mutex
}

// ofrepRelayBinary is the relay the suite starts: RELAY_BIN, else the binary `task build-relayproxy` writes.
func ofrepRelayBinary(t *testing.T) string {
	t.Helper()

	if bin := os.Getenv("RELAY_BIN"); bin != "" {
		return bin
	}

	bin, err := filepath.Abs(filepath.Join("..", "..", "..", "out", "bin", "semaphore"))
	require.NoError(t, err)

	return bin
}

// writeOFREPStore writes a file store: the flag file, and the flag set file that serves it to the key ofrepAPIKey.
func writeOFREPStore(t *testing.T, flagsYAML string) string {
	t.Helper()

	dir := t.TempDir()

	put := func(key, content string) {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), ofrepDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), []byte(content), ofrepFileMode))
	}

	put("flags/integration.yaml", flagsYAML)
	put("flagsets/integration.yaml",
		"name: integration\napiKeys: ["+ofrepAPIKey+"]\nflags:\n  - {key: flags/integration.yaml}\n")

	return dir
}

// freeLoopbackPortPair returns two distinct loopback ports that nothing listened on when probed.
// Both listeners stay open together before either closes so the two calls cannot return the same port.
func freeLoopbackPortPair(t *testing.T) (int, int) {
	t.Helper()

	ln1, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	ln2, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = ln1.Close()

		require.NoError(t, err)
	}

	addr1, ok := ln1.Addr().(*net.TCPAddr)
	require.True(t, ok)

	addr2, ok := ln2.Addr().(*net.TCPAddr)
	require.True(t, ok)

	require.NoError(t, ln1.Close())
	require.NoError(t, ln2.Close())

	return addr1.Port, addr2.Port
}

// startOFREPRelay starts the relay binary on a free loopback port, serving flagsYAML, and returns its base URL.
func startOFREPRelay(t *testing.T, flagsYAML string) string {
	t.Helper()

	store := writeOFREPStore(t, flagsYAML)

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap.yaml"))
	require.NoError(t, err)

	var lastErr error

	for range ofrepStartTries {
		port, opsPort := freeLoopbackPortPair(t)

		cfg := strings.NewReplacer(
			`address: ":1031"`, fmt.Sprintf(`address: "127.0.0.1:%d"`, port),
			`address: ":2031"`, fmt.Sprintf(`address: "127.0.0.1:%d"`, opsPort),
			"path: ./openfeature/provider_tests/store", "path: "+store,
			"pollInterval: 1s", "pollInterval: 1h",
		).Replace(string(raw))
		cfgPath := filepath.Join(t.TempDir(), "bootstrap.yaml")
		require.NoError(t, os.WriteFile(cfgPath, []byte(cfg), ofrepFileMode))

		baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)

		lastErr = runOFREPRelay(t, cfgPath, baseURL, fmt.Sprintf("http://127.0.0.1:%d", opsPort))
		if lastErr == nil {
			return baseURL
		}
	}

	require.NoError(t, lastErr)

	return ""
}

// runOFREPRelay starts the process and waits for /readyz, which the ops listener at opsURL serves; it stops the process
// with the test. It returns an error when the process exits first (the port was taken after the probe).
func runOFREPRelay(t *testing.T, cfgPath, baseURL, opsURL string) error {
	t.Helper()

	var output ofrepLog

	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), ofrepRelayBinary(t), "--config", cfgPath)
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())

	exited := make(chan struct{})

	go func() {
		//nolint:errcheck // best-effort subprocess cleanup in test
		_ = cmd.Wait()

		close(exited)
	}()

	t.Cleanup(func() {
		//nolint:errcheck // best-effort subprocess cleanup in test
		_ = cmd.Process.Signal(os.Interrupt)

		select {
		case <-exited:
		case <-time.After(ofrepStopTimeout):
			//nolint:errcheck // best-effort subprocess cleanup in test
			_ = cmd.Process.Kill()

			<-exited

			assert.Fail(t, "the relay did not exit after the interrupt and was killed", output.String())
		}
	})

	client := &http.Client{Timeout: ofrepReadyTimeout}
	deadline := time.NewTimer(ofrepReadyTimeout)

	defer deadline.Stop()

	for {
		select {
		case <-exited:
			return fmt.Errorf("relay exited before it was ready: %w", ofrepRelayExitError{output: output.String()})
		case <-deadline.C:
			require.FailNow(t, "relay not ready", "%s", output.String())
		//idioms:allow loopwait: standalone module cannot import pkgs/poller or pkgs/ctxwait
		case <-time.After(ofrepReadyTick):
			// /readyz answers for this process only once it logged the addresses it listens on (another process may
			// hold a port this one failed to bind), and it is still running
			if !ofrepListening(output.String(), baseURL, opsURL) || !ofrepReady(t, client, opsURL) {
				continue
			}

			select {
			case <-exited:
				return fmt.Errorf("relay exited before it was ready: %w", ofrepRelayExitError{output: output.String()})
			default:
				return nil
			}
		}
	}
}

// ofrepListening tells that the log of the process holds the addresses of both listeners: /readyz answers for this
// process only once it logged them (another process may hold a port this one failed to bind).
func ofrepListening(logged, baseURL, opsURL string) bool {
	return strings.Contains(logged, `"address":"`+strings.TrimPrefix(baseURL, "http://")+`"`) &&
		strings.Contains(logged, `"address":"`+strings.TrimPrefix(opsURL, "http://")+`"`)
}

// ofrepReady asks /readyz of the ops listener and tells whether it answered 200.
func ofrepReady(t *testing.T, client *http.Client, opsURL string) bool {
	t.Helper()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, opsURL+"/readyz", http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	if err != nil {
		return false
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	return resp.StatusCode == http.StatusOK
}

func (e ofrepRelayExitError) Error() string { return e.output }

func (l *ofrepLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.text.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *ofrepLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.text.String()
}
