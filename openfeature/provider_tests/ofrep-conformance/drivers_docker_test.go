//go:build docker

package ofrepconformance_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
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
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	// driverStartTimeout bounds the pull and the start of one driver image.
	driverStartTimeout = 5 * time.Minute
	// rowTimeout bounds one row, with the reloads of the relay it waits for.
	rowTimeout = 3 * time.Minute
	// registryEnv names a mirror of ghcr.io.
	registryEnv = "PROVIDER_IMAGE_REGISTRY"
	// relayHost is the name of the forwarded host port in the containers: one label, as the Java providers refuse a
	// name whose last label is not a public top level domain (testcontainers.HostInternal ends in "internal").
	relayHost = "relay"

	driverPort = "8080/tcp"
)

// relayStore is the file store of the relay under test: one flag set, with a key of its own, for each row.
type relayStore struct{ dir string }

func newRelayStore(t *testing.T) relayStore {
	t.Helper()

	store := relayStore{dir: t.TempDir()}

	for _, dir := range []string{"flags", "flagsets", "segments"} {
		require.NoError(t, os.Mkdir(filepath.Join(store.dir, dir), 0o750))
	}

	return store
}

// write replaces a file of the store in one step, so that the relay never reads a part of it.
func (s relayStore) write(t require.TestingT, name, content string) {
	staged := filepath.Join(s.dir, rand.Text())

	require.NoError(t, os.WriteFile(staged, []byte(content), 0o600))
	require.NoError(t, os.Rename(staged, filepath.Join(s.dir, name)))
}

// add declares the flag set of a row and returns its API key.
func (s relayStore) add(t *testing.T, name, flags, segments string) string {
	t.Helper()

	key := rand.Text()

	s.publish(t, name, flags)
	s.write(t, filepath.Join("segments", name+".yaml"), segments)
	s.write(t, filepath.Join("flagsets", name+".yaml"), fmt.Sprintf(
		"name: %[1]s\napiKeys: [%[2]s]\nflags:\n  - {key: flags/%[1]s.yaml}\nsegments:\n  - {key: segments/%[1]s.yaml}\n",
		name,
		key,
	))

	return key
}

// publish changes the flags of a flag set.
func (s relayStore) publish(t require.TestingT, name, flags string) {
	s.write(t, filepath.Join("flags", name+".yaml"), flags)
}

// startDriverRelay starts the relay of ../bootstrap.yaml in process, on free loopback ports, serving the store, and
// returns its port.
func startDriverRelay(t *testing.T, store relayStore, exported string) int {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap.yaml"))
	require.NoError(t, err)

	config := filepath.Join(t.TempDir(), "bootstrap.yaml")
	require.NoError(t, os.WriteFile(config, fmt.Appendf(raw, exporterConfig, exported), 0o600))

	base := startRelayAt(t, config, func(cfg *bootstrap.Config) {
		cfg.Connections["control"].File.Path = store.dir
	})

	parsed, err := url.Parse(base)
	require.NoError(t, err)

	port, err := strconv.Atoi(parsed.Port())
	require.NoError(t, err)

	return port
}

// aliasRelay names the forwarded host relayHost, beside the name testcontainers gives it: testcontainers adds that
// entry before it calls this.
func aliasRelay(host *container.HostConfig) {
	for _, entry := range host.ExtraHosts {
		if ip, found := strings.CutPrefix(entry, testcontainers.HostInternal+":"); found {
			host.ExtraHosts = append(host.ExtraHosts, relayHost+":"+ip)
		}
	}
}

// startDriver starts the driver of an image and returns its URL. The container is removed by the cleanup of the test,
// and by the reaper when the test run is killed. The container belongs to owner, the test that outlives the start t.
func startDriver(t, owner *testing.T, ref string, ports []int) string {
	t.Helper()

	if registry := os.Getenv(registryEnv); registry != "" {
		ref = registry + strings.TrimPrefix(ref, "ghcr.io")
	}

	ctx, cancel := context.WithTimeout(t.Context(), driverStartTimeout)
	defer cancel()

	ctr, err := testcontainers.Run(ctx, ref,
		testcontainers.WithExposedPorts(driverPort),
		testcontainers.WithHostPortAccess(ports...),
		testcontainers.WithHostConfigModifier(aliasRelay),
		testcontainers.WithWaitStrategyAndDeadline(driverStartTimeout,
			wait.ForHTTP("/v1/health").WithPort(driverPort).WithStartupTimeout(driverStartTimeout)),
	)
	testcontainers.CleanupContainer(owner, ctr)
	require.NoError(t, err, ref)

	endpoint, err := ctr.PortEndpoint(ctx, driverPort, "http")
	require.NoError(t, err)

	return endpoint
}

// startDrivers starts the driver of every image of ../compose.yaml at once and returns their URLs by image name.
func startDrivers(t *testing.T, ports ...int) map[string]string {
	t.Helper()

	images := composeImages(t)
	names := make([]string, 0, len(images))

	for name := range images {
		names = append(names, name)
	}

	slices.Sort(names)

	urls := make([]string, len(names))

	// the group returns when every parallel start has ended
	t.Run("start", func(group *testing.T) {
		for idx, name := range names {
			group.Run(name, func(step *testing.T) {
				step.Parallel()

				urls[idx] = startDriver(step, t, images[name], ports)
			})
		}
	})

	out := make(map[string]string, len(names))
	for idx, name := range names {
		require.NotEmpty(t, urls[idx], "driver %s did not start", name)

		out[name] = urls[idx]
	}

	return out
}

// TestProviderImages starts the relay of this checkout and the client drivers of ../compose.yaml
// (https://github.com/BlackbirdWorks/ofrep-providers), then runs one row for each client and feature. A driver holds
// the real SDK and provider and answers what they answer; every flag, change and expectation is here.
func TestProviderImages(t *testing.T) {
	t.Parallel()

	store := newRelayStore(t)
	features := driverFeatures(t)
	clients := driverClients(t)
	segments := fixture.ReadString(t, driverFixtures, "driver_segments.yaml")

	var rows []driverRow

	for _, feature := range features {
		for _, client := range clients {
			if !feature.applies(client) {
				continue
			}

			name := "r" + strconv.Itoa(len(rows))
			rows = append(rows, driverRow{
				feature: feature,
				client:  client,
				store:   store,
				set:     name,
				key:     store.add(t, name, feature.flags, segments),
			})
		}
	}

	exported := t.TempDir()
	port := startDriverRelay(t, store, exported)
	proxy := startRelayProxy(t, port)
	drivers := startDrivers(t, port, proxy.port)

	assertDriverHealth(t, drivers, clients)

	relayURL := "http://" + net.JoinHostPort(relayHost, strconv.Itoa(port))
	proxyURL := "http://" + net.JoinHostPort(relayHost, strconv.Itoa(proxy.port))

	for _, row := range rows {
		t.Run(row.client.String()+"/"+row.feature.name, func(t *testing.T) {
			t.Parallel()

			row.relayURL, row.driverURL, row.exported = relayURL, drivers[row.client.image], exported
			row.proxy, row.proxyURL = proxy, proxyURL

			ctx, cancel := context.WithTimeout(t.Context(), rowTimeout)
			defer cancel()

			row.feature.run(ctx, t, &row)
		})
	}
}

// assertDriverHealth checks that the drivers hold exactly the clients of the table, in the versions that the
// compatibility table of the documentation names.
func assertDriverHealth(t *testing.T, drivers map[string]string, clients []providerClient) {
	t.Helper()

	want := make(map[string]string, len(clients))
	for _, client := range clients {
		want[client.String()] = client.version
	}

	got := make(map[string]string, len(clients))

	for image, base := range drivers {
		status, raw := call(t.Context(), t, http.MethodGet, base+"/v1/health", nil)
		require.Equal(t, http.StatusOK, status, "%s", raw)

		var health driverHealth

		decodeAnswer(t, raw, &health)

		for _, provider := range health.Providers {
			got[image+"/"+provider.Kind] = provider.Version
		}
	}

	assert.Equal(t, want, got, "the clients of the drivers or their versions differ from the table: check the "+
		"expectations and docs/userguide/reference/client-compatibility.md against the new release")
}
