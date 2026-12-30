//go:build docker

package ofrepconformance_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	// registryEnv names a mirror of the registries of the images, without a scheme. It must serve the images of all of
	// them.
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
func startDriverRelay(t *testing.T, store relayStore, exported, valkey string) int {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap.yaml"))
	require.NoError(t, err)

	// the segment stores of the compatibility rows, one of them with nothing behind it, and a low bound on the size of
	// a segment that in process clients get
	edited := strings.Replace(string(raw), "connections:\n", fmt.Sprintf(
		"connections:\n  audiences: {type: valkey, addresses: [%q], forceSingleClient: true}\n"+
			"  unreachable: {type: redis, addresses: [\"127.0.0.1:1\"]}\n", valkey), 1)
	edited = strings.Replace(edited, "inProcessEvaluation: true",
		"inProcessEvaluation: {enabled: true, maxInlinedSegmentSize: {ids: 2, bytes: 64KiB}}", 1)
	edited += fmt.Sprintf(exporterConfig, filepath.Join(exported, featuresDir), filepath.Join(exported, trackingDir))

	config := filepath.Join(t.TempDir(), "bootstrap.yaml")
	require.NoError(t, os.WriteFile(config, []byte(edited), 0o600))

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

// mirrored is an image reference with its registry replaced by the mirror of registryEnv, when one is set.
func mirrored(ref string) string {
	registry := os.Getenv(registryEnv)
	if registry == "" {
		return ref
	}

	_, path, _ := strings.Cut(ref, "/")

	return registry + "/" + path
}

// startDriver starts the driver of an image and returns its URL. The container is removed by the cleanup of the test,
// and by the reaper when the test run is killed. It can be called from any goroutine.
func startDriver(t *testing.T, ref string, ports []int) (string, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), driverStartTimeout)
	defer cancel()

	ctr, err := testcontainers.Run(ctx, ref,
		testcontainers.WithExposedPorts(driverPort),
		testcontainers.WithHostPortAccess(ports...),
		testcontainers.WithHostConfigModifier(aliasRelay),
		testcontainers.WithWaitStrategyAndDeadline(driverStartTimeout,
			wait.ForHTTP("/v1/health").WithPort(driverPort).WithStartupTimeout(driverStartTimeout)),
	)
	testcontainers.CleanupContainer(t, ctr)

	if err != nil {
		return "", fmt.Errorf("starting %s: %w", ref, err)
	}

	endpoint, err := ctr.PortEndpoint(ctx, driverPort, "http")
	if err != nil {
		return "", fmt.Errorf("endpoint of %s: %w", ref, err)
	}

	return endpoint, nil
}

// startDrivers starts the driver of every image at once and returns their URLs by image name. It uses no subtests, so
// that -run can select one row.
func startDrivers(t *testing.T, images map[string]string, ports ...int) map[string]string {
	t.Helper()

	names := slices.Sorted(maps.Keys(images))
	urls := make([]string, len(names))
	failures := make([]error, len(names))

	var group sync.WaitGroup

	for idx, name := range names {
		group.Go(func() { urls[idx], failures[idx] = startDriver(t, mirrored(images[name]), ports) })
	}

	group.Wait()
	require.NoError(t, errors.Join(failures...))

	out := make(map[string]string, len(names))
	for idx, name := range names {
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
	clients := driverClients()
	segments := fixture.ReadString(t, driverFixtures, "driver_segments.yaml")

	images := composeImages(t)
	audiences := startAudiences(t, mirrored(images[valkeyService]))
	delete(images, valkeyService)

	var rows []driverRow

	addRow := func(feature driverFeature, client providerClient) {
		name := "r" + strconv.Itoa(len(rows))
		held := segments

		if feature.segments != "" {
			held = strings.ReplaceAll(feature.segments, setMarker, name)
			audiences.seed(t, name)
		}

		rows = append(rows, driverRow{
			feature: feature, client: client, store: store, set: name, audiences: audiences,
			key: store.add(t, name, feature.flags, held),
		})
	}

	for _, feature := range features {
		for _, client := range clients {
			if feature.applies(client) {
				addRow(feature, client)
			}
		}
	}

	file := loadSequences(t)
	ports := make([]int, 0, len(file.Sequences)+2)

	for idx := range file.Sequences {
		seq, lb := &file.Sequences[idx], startBalancer(t)
		ports = append(ports, lb.port)
		rows = append(rows, driverRow{
			client: providerClient{image: imageJS, kind: kindOfrepWeb}, set: "s" + strconv.Itoa(idx),
			feature: driverFeature{name: "sequence: " + seq.Name, run: sequenceFeature(file, seq, lb)},
		})
	}

	exported := t.TempDir()
	port := startDriverRelay(t, store, exported, audiences.address)
	proxy := startRelayProxy(t, port)
	ports = append(ports, port, proxy.port)
	own := make(map[int]*relayProxy)

	for idx := range rows {
		if rows[idx].feature.ownProxy {
			own[idx] = startRelayProxy(t, port)
			ports = append(ports, own[idx].port)
		}
	}

	drivers := startDrivers(t, images, ports...)

	assertDriverHealth(t, drivers, clients)

	relayURL := "http://" + net.JoinHostPort(relayHost, strconv.Itoa(port))
	proxyURL := func(p *relayProxy) string { return "http://" + net.JoinHostPort(relayHost, strconv.Itoa(p.port)) }

	for idx, row := range rows {
		t.Run(row.client.String()+"/"+row.feature.name, func(t *testing.T) {
			t.Parallel()

			row.relayURL, row.driverURL, row.exported = relayURL, drivers[row.client.image], exported
			row.proxy = proxy

			if mine, found := own[idx]; found {
				row.proxy = mine
			}

			row.proxyURL = proxyURL(row.proxy)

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

	want := make(map[string]driverProvider, len(clients))

	for name, pin := range providerPins() {
		_, kind, _ := strings.Cut(name, "/")
		want[name] = driverProvider{
			Kind: kind, SDK: pin.pkg, Version: pin.version,
			OpenFeature: openFeatureID{SDK: pin.sdk, Version: pin.sdkVersion},
		}
	}

	got := make(map[string]driverProvider, len(clients))

	for image, base := range drivers {
		status, raw := call(t.Context(), t, http.MethodGet, base+"/v1/health", nil)
		require.Equal(t, http.StatusOK, status, "%s", raw)

		var health driverHealth

		decodeAnswer(t, raw, &health)

		for _, provider := range health.Providers {
			got[image+"/"+provider.Kind] = provider
		}
	}

	assert.Equal(t, want, got, "the clients of the drivers or their versions differ from the table: check the "+
		"expectations and docs/userguide/reference/client-compatibility.md against the new release")
}
