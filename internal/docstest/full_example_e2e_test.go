package docstest_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	exampleDir    = "../../examples/full"
	exampleReadme = exampleDir + "/README.md"
	// exampleSlot is the port slot of the full example, after the slots of the pages (see pagePort).
	exampleSlot      = 4
	exampleReadyWait = time.Minute
	exampleReadyTick = 100 * time.Millisecond
	exampleClientRun = 2 * time.Minute
)

// ready reports whether the ready route of the relay answers 200.
func ready(ctx context.Context, client *http.Client, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return false
	}

	resp, err := client.Do(req)
	if err != nil {
		return false
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	return resp.StatusCode == http.StatusOK
}

// startExampleRelay copies the two example files unchanged into a directory of the test, starts the relay there with
// the two addresses of the slot, and returns the client address once the relay is ready.
func startExampleRelay(t *testing.T) string {
	t.Helper()

	work := t.TempDir()

	for _, name := range []string{"bootstrap.example.yaml", "flags.example.yaml"} {
		data, err := os.ReadFile(filepath.Join(exampleDir, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(work, name), data, 0o600))
	}

	api := "127.0.0.1:" + pagePort("1031", exampleSlot)
	ops := "127.0.0.1:" + pagePort("1032", exampleSlot)

	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))

	var logs bytes.Buffer

	cmd := exec.CommandContext(ctx, filepath.Join(buildBinaries(t), "semaphore"),
		"--config", "bootstrap.example.yaml", "--listen", api, "--ops-listen", ops)
	cmd.Dir = work
	cmd.Stdout, cmd.Stderr = &logs, &logs
	cmd.WaitDelay = pipeWait

	require.NoError(t, cmd.Start())

	t.Cleanup(func() {
		cancel()

		//nolint:errcheck // best-effort subprocess cleanup in test
		_ = cmd.Wait()
	})

	readyCtx, stop := context.WithTimeout(t.Context(), exampleReadyWait)
	defer stop()

	// the test waits for the example relay to answer ready, retrying every exampleReadyTick until a deadline
	ticks, stopTicks := poller.NewTicker(exampleReadyTick)
	defer stopTicks()

	client := testclient.New(t)

	for !ready(readyCtx, client, "http://"+ops+"/readyz") {
		select {
		case <-readyCtx.Done():
			require.FailNow(t, "the relay of the example is not ready", "log:\n%s", logs.String())
		case <-ticks:
		}
	}

	return "http://" + api
}

// runExampleClient runs the client of the example as a user does: go run in its directory, which is a module of its own
// that takes the OpenFeature SDK and the OFREP provider from the module proxy. A client that cannot be built fails the
// test. It returns what the client printed.
func runExampleClient(t *testing.T, args ...string) (string, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), exampleClientRun)
	defer cancel()

	var stdout, stderr bytes.Buffer

	run := exec.CommandContext(ctx, "go", append([]string{"run", "."}, args...)...)
	run.Dir = filepath.Join(exampleDir, "client")

	run.Env = append(os.Environ(), "GOWORK=off")
	run.Stdout, run.Stderr = &stdout, &stderr
	run.WaitDelay = pipeWait

	err := run.Run()
	if err != nil {
		return stdout.String(), fmt.Errorf("client: %w: %s", err, stderr.String())
	}

	return stdout.String(), nil
}

// The README of the example is true: the relay starts from the two example files as they are, the client gets two
// answers for the two users and the values of two more flags, and the output of the README is the output of the client.
func TestFullExampleRunsAsWritten(t *testing.T) {
	t.Parallel()

	address := startExampleRelay(t)

	got, err := runExampleClient(t, "-url", address)
	require.NoError(t, err)

	assert.Equal(t, "banner-text for user-1 (country US): Welcome (variant standard)\n"+
		"banner-text for user-2 (country FR): Bienvenue (variant french)\n"+
		"new-checkout for user-1: true (variant enabled)\n"+
		"checkout-limits for user-1: map[maxItems:10 maxTotal:500] (variant small)\n", got)

	var shown string

	for _, block := range fences(t, exampleReadme) {
		if block.lang == "text" && strings.HasPrefix(block.body, "banner-text for") {
			shown = block.body
		}
	}

	assert.Equal(t, strings.TrimSpace(shown), strings.TrimSpace(got), "the README shows the output of the client")

	_, err = runExampleClient(t, "-url", address, "-key", "wrong-key")
	require.Error(t, err, "a wrong key makes the client fail")
	assert.Contains(t, err.Error(), "hint: is the relay running at the address of -url, and is -key the API key",
		"the failure carries the hint")
	assert.NotContains(t, err.Error(), "wrong-key", "the key is never printed")
}

// The two example files stay valid: a change of the schema that breaks them fails here, as it fails a page.
func TestFullExampleFilesAreValid(t *testing.T) {
	t.Parallel()

	t.Run("bootstrap", func(t *testing.T) {
		t.Parallel()

		data, err := os.ReadFile(filepath.Join(exampleDir, "bootstrap.example.yaml"))
		require.NoError(t, err)

		_, err = bootstrap.Parse(data, nil, loadOptions())
		require.NoError(t, err)
	})

	t.Run("flags", func(t *testing.T) {
		t.Parallel()

		data, err := os.ReadFile(filepath.Join(exampleDir, "flags.example.yaml"))
		require.NoError(t, err)

		flags, info, err := flagspec.UnmarshalFlags(data, "yaml")
		require.NoError(t, err)
		require.NoError(t, flagspec.ValidateFlags(flags))
		assert.Empty(t, info.UnknownFields)
		assert.Len(t, flags, 4)
	})
}
