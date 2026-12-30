//go:build docker

package ofrepconformance_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	// imageTimeout bounds one row: the pull of its image and the run of its suite.
	imageTimeout = 10 * time.Minute
	// imageLogTimeout bounds the reading of the log of an image, also after imageTimeout.
	imageLogTimeout = 30 * time.Second
	// imageLogTail is the number of lines of the log of a failed image that the test reports.
	imageLogTail = 100
	// The images with more than one suite.
	imageGo   = "go"
	imageJava = "java"
	// registryEnv names a mirror of ghcr.io.
	registryEnv = "PROVIDER_IMAGE_REGISTRY"
	// relayHost is the name of the forwarded host port in the containers: one label, as the Java providers refuse a
	// name whose last label is not a public top level domain (testcontainers.HostInternal ends in "internal").
	relayHost = "relay"

	// The flag sets of the relay: the scenario flags and the flags of the GO Feature Flag provider suites.
	suiteOfrep = "ofrep"
	suiteGoff  = "goff"
)

// imageRelay is the relay the images run against.
type imageRelay struct {
	ofrepKey, goffKey string
	port              int
}

// startImageRelay starts the relay of bootstrap.yaml in process, on free loopback ports, with the two flag sets of the
// images under keys of this run.
func startImageRelay(t *testing.T) imageRelay {
	t.Helper()

	relay := imageRelay{ofrepKey: rand.Text(), goffKey: rand.Text()}
	store := t.TempDir()

	for _, dir := range []string{"flags", "flagsets"} {
		require.NoError(t, os.Mkdir(filepath.Join(store, dir), 0o750))
	}

	sets := []struct{ name, key, flags string }{
		{name: suiteOfrep, key: relay.ofrepKey, flags: filepath.Join("..", "ofrep-scenarios", "flags.yaml")},
		{name: suiteGoff, key: relay.goffKey, flags: filepath.Join("..", "flags.yaml")},
	}
	for _, set := range sets {
		flags, err := os.ReadFile(set.flags)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(store, "flags", set.name+".yaml"), flags, 0o600))

		file := fmt.Sprintf("name: %s\napiKeys: [%s]\nflags:\n  - {key: flags/%s.yaml}\n", set.name, set.key, set.name)
		require.NoError(t, os.WriteFile(filepath.Join(store, "flagsets", set.name+".yaml"), []byte(file), 0o600))
	}

	base := startRelayAt(t, filepath.Join("..", "bootstrap.yaml"), func(cfg *bootstrap.Config) {
		cfg.Connections["control"].File.Path = store
	})

	parsed, err := url.Parse(base)
	require.NoError(t, err)

	relay.port, err = strconv.Atoi(parsed.Port())
	require.NoError(t, err)

	return relay
}

// bindScenarios mounts the scenarios read-only and names the forwarded host relayHost, beside the name testcontainers
// gives it: testcontainers adds that entry before it calls this.
func bindScenarios(scenarios string) func(*container.HostConfig) {
	return func(host *container.HostConfig) {
		host.Binds = append(host.Binds, scenarios+":/scenarios:ro")

		for _, entry := range host.ExtraHosts {
			if ip, found := strings.CutPrefix(entry, testcontainers.HostInternal+":"); found {
				host.ExtraHosts = append(host.ExtraHosts, relayHost+":"+ip)
			}
		}
	}
}

// logTail returns the last lines of the log of the container.
func logTail(t *testing.T, ctr testcontainers.Container) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), imageLogTimeout)
	defer cancel()

	logs, err := ctr.Logs(ctx)
	require.NoError(t, err)

	defer func() { assert.NoError(t, logs.Close()) }()

	raw, err := io.ReadAll(logs)
	require.NoError(t, err)

	lines := strings.Split(string(raw), "\n")

	return strings.Join(lines[max(0, len(lines)-imageLogTail):], "\n")
}

// TestProviderImages runs the provider images of ../compose.yaml (their tests and their contract are in
// https://github.com/BlackbirdWorks/ofrep-providers) against a relay of this checkout, one row per image and suite.
// An image gets the address of that relay only: a host port that testcontainers forwards to the loopback port the
// test holds. The containers are removed by the cleanup of the test, and by the reaper when the test run is killed.
func TestProviderImages(t *testing.T) {
	t.Parallel()

	rows := []struct{ image, suite string }{
		{image: imageGo, suite: suiteOfrep},
		{image: imageGo, suite: suiteGoff},
		{image: "js-server", suite: suiteOfrep},
		{image: "js-web", suite: suiteOfrep},
		{image: "js-goff", suite: suiteGoff},
		{image: "python", suite: suiteOfrep},
		{image: imageJava, suite: suiteOfrep},
		{image: imageJava, suite: suiteGoff},
		{image: "dotnet", suite: suiteOfrep},
		{image: "dotnet-goff", suite: suiteGoff},
		{image: "dotnet-inprocess", suite: suiteGoff},
	}

	images := composeImages(t)

	pinnedNames := make([]string, 0, len(images))
	for name := range images {
		pinnedNames = append(pinnedNames, name)
	}

	rowNames := make([]string, 0, len(rows))
	for _, row := range rows {
		rowNames = append(rowNames, row.image)
	}

	slices.Sort(rowNames)
	require.ElementsMatch(t, pinnedNames, slices.Compact(rowNames), "every image of compose.yaml has a row")

	scenarios, err := filepath.Abs(filepath.Join("..", "ofrep-scenarios"))
	require.NoError(t, err)

	relay := startImageRelay(t)

	for _, row := range rows {
		t.Run(row.image+"/"+row.suite, func(t *testing.T) {
			t.Parallel()

			ref := images[row.image]
			if registry := os.Getenv(registryEnv); registry != "" {
				ref = registry + strings.TrimPrefix(ref, "ghcr.io")
			}

			ctx, cancel := context.WithTimeout(t.Context(), imageTimeout)
			defer cancel()

			ctr, runErr := testcontainers.Run(ctx, ref,
				testcontainers.WithHostPortAccess(relay.port),
				testcontainers.WithEnv(map[string]string{
					"RELAY_URL":           "http://" + net.JoinHostPort(relayHost, strconv.Itoa(relay.port)),
					"RELAY_API_KEY":       relay.ofrepKey,
					"RELAY_FLAGS_API_KEY": relay.goffKey,
					"SUITES":              row.suite,
					// the results stay in the container, so that no file of its user is left on the host
					"RESULTS_DIR": "/tmp",
				}),
				testcontainers.WithHostConfigModifier(bindScenarios(scenarios)),
				testcontainers.WithWaitStrategyAndDeadline(imageTimeout,
					wait.ForExit().WithExitTimeout(imageTimeout)),
			)
			testcontainers.CleanupContainer(t, ctr)

			if runErr != nil && ctr != nil {
				require.NoError(t, runErr, logTail(t, ctr))
			}

			require.NoError(t, runErr)

			state, stateErr := ctr.State(ctx)
			require.NoError(t, stateErr)

			if state.ExitCode != 0 {
				assert.Zero(t, state.ExitCode, "%s failed; the end of its log:\n%s", ref, logTail(t, ctr))
			}
		})
	}
}
