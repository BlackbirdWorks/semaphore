package integrationtests_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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

// writeOFREPStore writes a file store with one generation: the flag document served to the key ofrepAPIKey.
func writeOFREPStore(t *testing.T, flagsYAML string) string {
	t.Helper()

	dir := t.TempDir()

	object := func(content string) (string, string, int) {
		sum := sha256.Sum256([]byte(content))
		hexSum := hex.EncodeToString(sum[:])
		rel := filepath.Join("objects", "sha256", hexSum[:2], hexSum+".yaml")
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(rel)), ofrepDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(dir, rel), []byte(content), ofrepFileMode))

		return filepath.ToSlash(rel), hexSum, len(content)
	}

	entry := func(name, kind, content string) string {
		key, sum, size := object(content)

		return "  - name: " + name + "\n    kind: " + kind + "\n    connection: control\n    key: " + key +
			"\n    format: yaml\n    checksum:\n      algorithm: sha256\n      value: " + strconv.Quote(sum) +
			"\n    size: " + strconv.Itoa(size) + "\n"
	}

	flagSets := "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: integration\n" +
		"    sources:\n      - integration-flags\n    apiKeys:\n      - " + ofrepAPIKey + "\n"
	manifest := "apiVersion: semaphore/v1\nkind: Manifest\nchannel: stable\ngeneration: 1\nobjects:\n" +
		entry("flagsets", "flagSets", flagSets) + entry("integration-flags", "flags", flagsYAML)

	require.NoError(t, os.MkdirAll(filepath.Join(dir, "manifests"), ofrepDirMode))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifests", "stable.yaml"), []byte(manifest), ofrepFileMode))

	return dir
}

// startOFREPRelay starts the relay binary on a free loopback port, serving flagsYAML, and returns its base URL.
func startOFREPRelay(t *testing.T, flagsYAML string) string {
	t.Helper()

	store := writeOFREPStore(t, flagsYAML)

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap.yaml"))
	require.NoError(t, err)

	var lastErr error

	for range ofrepStartTries {
		listener, listenErr := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, listenErr)

		addr, ok := listener.Addr().(*net.TCPAddr)
		require.True(t, ok)
		require.NoError(t, listener.Close())

		cfg := strings.NewReplacer(
			`address: ":1031"`, fmt.Sprintf(`address: "127.0.0.1:%d"`, addr.Port),
			"path: ./openfeature/provider_tests/store", "path: "+store,
			"pollInterval: 1s", "pollInterval: 1h",
		).Replace(string(raw))
		cfgPath := filepath.Join(t.TempDir(), "bootstrap.yaml")
		require.NoError(t, os.WriteFile(cfgPath, []byte(cfg), ofrepFileMode))

		baseURL := fmt.Sprintf("http://127.0.0.1:%d", addr.Port)

		lastErr = runOFREPRelay(t, cfgPath, baseURL)
		if lastErr == nil {
			return baseURL
		}
	}

	require.NoError(t, lastErr)

	return ""
}

// runOFREPRelay starts the process and waits for /readyz; it stops the process with the test. It returns an error
// when the process exits first (the port was taken after the probe).
func runOFREPRelay(t *testing.T, cfgPath, baseURL string) error {
	t.Helper()

	var output ofrepLog

	cmd := exec.CommandContext(t.Context(), ofrepRelayBinary(t), "--config", cfgPath)
	cmd.Stdout = &output
	cmd.Stderr = &output
	cmd.WaitDelay = ofrepStopTimeout
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	require.NoError(t, cmd.Start())

	exited := make(chan struct{})

	go func() {
		_ = cmd.Wait()

		close(exited)
	}()

	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)

		select {
		case <-exited:
		case <-time.After(ofrepStopTimeout):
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
		case <-time.After(ofrepReadyTick):
			// /readyz answers for this process only once it logged the address it listens on (another process may
			// hold the port this one failed to bind), and it is still running
			if !strings.Contains(output.String(), `"address":"`+strings.TrimPrefix(baseURL, "http://")+`"`) {
				continue
			}

			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/readyz", http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			if err == nil {
				_ = resp.Body.Close()

				if resp.StatusCode == http.StatusOK {
					select {
					case <-exited:
						return fmt.Errorf(
							"relay exited before it was ready: %w",
							ofrepRelayExitError{output: output.String()},
						)
					default:
						return nil
					}
				}
			}
		}
	}
}

type ofrepRelayExitError struct{ output string }

func (e ofrepRelayExitError) Error() string { return e.output }

// ofrepLog is the output of the relay process: written by the process copy goroutines, read by the test.
type ofrepLog struct {
	text strings.Builder
	mu   sync.Mutex
}

func (l *ofrepLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.text.Write(p)
}

func (l *ofrepLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.text.String()
}
