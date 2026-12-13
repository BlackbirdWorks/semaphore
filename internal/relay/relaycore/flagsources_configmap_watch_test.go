package relaycore_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// flagKey and setKey are the data keys of the flag file and the flag set file of the rows.
const (
	hostKube     = "kube.test"
	kubeEndpoint = "https://" + hostKube
	flagKey      = "flags/a.yaml"
	setKey       = "flagsets/one.yaml"
)

func newKubeMem(t *testing.T, extra func(*relaycore.Deps)) (*kubefake.Server, *memhttp.Net, *rig) {
	t.Helper()

	return newKubeMemWith(t, "", nil, extra)
}

func newKubeMemWith(
	t *testing.T, connExtra string, arrange func(*kubefake.Server), extra func(*relaycore.Deps),
) (*kubefake.Server, *memhttp.Net, *rig) {
	t.Helper()

	api := kubefake.New()
	api.Create("flags", "sets", map[string]string{
		flagKey: string(flagsYAML(1)), setKey: setFileOne,
	})

	if arrange != nil {
		arrange(api)
	}

	network := memhttp.New()
	network.HandleStream(hostKube, api)

	opts := secretOptions(nil)
	deps, harness := newBubbleDeps(t, opts)
	deps.HTTPTransport = network

	if extra != nil {
		extra(deps)
	}

	doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
		"    configMap: sets\n    endpoint: " + kubeEndpoint + "\n" + connExtra +
		quietTail(httpSources("kube", setKey), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)

	return api, network, harness
}

// The watch of a kubernetesConfigMap connection asks the change source for a pass at once: a change of the ConfigMap is
// served without a tick of the reader. With the watch off, or refused by the API server, the change waits for the poll
// and the flags stay served.
func TestE2E_FlagSourcesConfigMapWatch(t *testing.T) {
	t.Parallel()

	type watchRow struct {
		arrange   func(*kubefake.Server)
		conn      string
		wantState string
		wantTick  bool
		wantNone  bool
	}

	table := map[string]watchRow{
		"the watch is on by default": {wantState: configmapstore.WatchWatching},
		"the watch is off":           {conn: watchOffLine, wantTick: true, wantNone: true},
		"the API server refuses the watch": {
			arrange:   func(api *kubefake.Server) { api.FailWatch(403) },
			wantState: configmapstore.WatchPollingOnly, wantTick: true,
		},
	}

	rows(t, table, func(t *testing.T, tt watchRow) {
		t.Helper()

		api, _, harness := newKubeMemWith(t, tt.conn, tt.arrange, nil)
		first := harness.awaitFirstPull(t)

		if tt.wantNone {
			watches := harness.core.Status().KubernetesWatches
			require.Len(t, watches, 1)
			assert.Equal(t, configmapstore.WatchOff, watches[0].Watch.State, "no watch is run: it says so")
			assert.Zero(t, api.Watches())
		} else {
			if tt.wantState == configmapstore.WatchWatching {
				<-api.WatchOpened()
			}

			synctest.Wait()

			watches := harness.core.Status().KubernetesWatches
			require.Len(t, watches, 1)
			assert.Equal(t, tt.wantState, watches[0].Watch.State)
			assert.Equal(t, "kube", watches[0].Connection)
		}

		api.SetKey("flags", "sets", flagKey, flagsYAML(10))

		if tt.wantTick {
			harness.poll(t)
		}

		harness.awaitGeneration(t, first+1)
		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 10)

		if !tt.wantTick {
			status := harness.core.Status().KubernetesWatches
			require.Len(t, status, 1)
			assert.Positive(t, status[0].Watch.Events, "the watch asked for the pass")
		}
	})
}

// With the watch on, an outage of the API server keeps the flags, says its piece once in the log (the watch once, the
// poll once), and the watch is back by itself when the server is.
func TestE2E_FlagSourcesConfigMapWatchOutage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		logger, logs := slogutil.NewObserver(slog.LevelDebug)
		api, network, harness := newKubeMem(t, func(d *relaycore.Deps) { d.Logger = logger })
		first := harness.awaitFirstPull(t)

		<-api.WatchOpened()
		synctest.Wait()

		before := len(network.Requests())

		// the API server goes away, and the stream that was open ends
		api.Fail(http.StatusServiceUnavailable)
		api.CloseWatches()
		<-network.Reached(before + 1)
		synctest.Wait()

		watches := harness.core.Status().KubernetesWatches
		require.Len(t, watches, 1)
		assert.Equal(t, configmapstore.WatchRetrying, watches[0].Watch.State)

		for range 3 {
			harness.poll(t)
		}

		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

		watchWarnings := logs.FilterMessageSnippet("the ConfigMap watch is not available").All()
		assert.Len(t, watchWarnings, 1, "the watch says it once")
		assert.Len(t, logs.FilterMessageSnippet("the pass failed").All(), 1, "the poll says it once")
		assert.Equal(t, uint64(0), harness.core.Status().FlagSources.Data.Generation-first, "nothing changed")

		// back: the watch opens again by itself, and a change is served without a tick
		api.Fail(0)

		<-api.WatchOpened()
		synctest.Wait()

		watches = harness.core.Status().KubernetesWatches
		require.Len(t, watches, 1)
		assert.Equal(t, configmapstore.WatchWatching, watches[0].Watch.State)

		api.SetKey("flags", "sets", flagKey, flagsYAML(7))

		// the lanes are in their backoff after the failed passes: a notification never makes them ask a store that was
		// failing, so the change is read at the next scheduled pass
		harness.poll(t)
		harness.awaitGeneration(t, first+1)
		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 7)
	})
}

// A kubeconfig that turns the check of the certificate off is said at the start, and /info has the flag.
// The requests are served from memory under the transport seam, so no TLS handshake happens here: the handshake with
// insecure-skip-tls-verify against a TLS server is proved in the store package
// (TestConfigMapStore_Kubeconfig_InsecureTLS); this test proves the log line and the flag of /info through the core.
func TestE2E_FlagSourcesConfigMapInsecureKubeconfig(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		api := kubefake.New()
		api.Create("flags", "sets", map[string]string{flagKey: string(flagsYAML(1)), setKey: setFileOne})

		network := memhttp.New()
		network.HandleStream(hostKube, api)

		kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
		text := "apiVersion: v1\nkind: Config\ncurrent-context: c\nclusters:\n- name: c\n  cluster:\n    server: " +
			kubeEndpoint +
			"\n    insecure-skip-tls-verify: true\nusers:\n- name: u\n  user: {token: t}\n" +
			"contexts:\n- name: c\n  context: {cluster: c, user: u}\n"
		require.NoError(t, os.WriteFile(kubeconfig, []byte(text), 0o600))

		opts := secretOptions(nil)
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = network
		logger, logs := slogutil.NewObserver(slog.LevelDebug)
		deps.Logger = logger

		doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
			"    configMap: sets\n    kubeconfig: " + kubeconfig + "\n    watch: false\n" +
			quietTail(httpSources("kube", setKey), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitFirstPull(t)

		warned := logs.FilterMessageSnippet("skips the verification").All()
		require.Len(t, warned, 1)
		assert.Equal(t, "kube", warned[0].ContextMap()["connection"])

		watches := harness.core.Status().KubernetesWatches
		require.Len(t, watches, 1)
		assert.True(t, watches[0].InsecureTLS)
	})
}

// A served ConfigMap that goes away, or a data key that goes from it, never takes the flags with it: they stay served
// from memory. The ConfigMap itself being missing is a failure of the source (the container: logged, shown in the
// status, recovered when it is back); the data key missing from a ConfigMap that is there is a problem of that flag set
// file (kept previous, as for every flag set file named by its key).
func TestE2E_FlagSourcesConfigMapDeletion(t *testing.T) {
	t.Parallel()

	type deletionRow struct {
		remove        func(*kubefake.Server)
		restore       func(*kubefake.Server)
		wantContainer bool
		watch         bool
	}

	cases := []struct {
		remove        func(*kubefake.Server)
		restore       func(*kubefake.Server)
		name          string
		wantContainer bool
	}{
		{
			name:    "the data key is removed",
			remove:  func(api *kubefake.Server) { api.RemoveKey("flags", "sets", setKey) },
			restore: func(api *kubefake.Server) { api.SetKey("flags", "sets", setKey, []byte(setFileOne)) },
		},
		{
			name:   "the ConfigMap is deleted",
			remove: func(api *kubefake.Server) { api.DeleteConfigMap("flags", "sets") },
			restore: func(api *kubefake.Server) {
				api.Create("flags", "sets", map[string]string{flagKey: string(flagsYAML(1)), setKey: setFileOne})
			},
			wantContainer: true,
		},
	}

	table := map[string]deletionRow{}

	for _, tc := range cases {
		for _, watch := range []bool{true, false} {
			table[fmt.Sprintf("%s, watch %t", tc.name, watch)] = deletionRow{
				remove: tc.remove, restore: tc.restore, wantContainer: tc.wantContainer, watch: watch,
			}
		}
	}

	rows(t, table, func(t *testing.T, tt deletionRow) {
		t.Helper()

		api, _, harness := newKubeMemWith(t, "    watch: "+strconv.FormatBool(tt.watch)+"\n", nil, nil)
		harness.awaitFirstPull(t)

		if tt.watch {
			<-api.WatchOpened()
		}

		tt.remove(api)

		if tt.watch {
			synctest.Wait()
		} else {
			harness.poll(t)
			synctest.Wait()
		}

		require.True(t, problemOf(harness, tt.wantContainer))
		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

		status := harness.core.Status().FlagSources

		if tt.wantContainer {
			assert.NotEmpty(
				t,
				status.Source.LastError,
				"a missing ConfigMap is a failure of the source, shown in the status",
			)
			require.Len(t, status.Data.Invalid, 1)
			assert.True(t, status.Data.Invalid[0].KeptPrevious)
			assert.Contains(
				t,
				status.Data.Invalid[0].Reason,
				"could not be read now",
				"a failure, not a missing object",
			)
		} else {
			require.Len(t, status.Data.Invalid, 1)
			assert.True(t, status.Data.Invalid[0].KeptPrevious)
			assert.Contains(t, status.Data.Invalid[0].Reason, "the object does not exist")
		}

		// it is back: the source recovers by itself at its next pass
		tt.restore(api)
		harness.poll(t)
		synctest.Wait()

		recovered := harness.core.Status().FlagSources
		assert.Empty(t, recovered.Source.LastError)
		assert.Empty(t, recovered.Data.Invalid)
	})
}

// problemOf tells that the status shows what the row removed.
func problemOf(harness *rig, container bool) bool {
	status := harness.core.Status().FlagSources

	// the source says it first, the flag data a moment later: both must show it
	return len(status.Data.Invalid) > 0 && (!container || status.Source.LastError != "")
}

// The reads that the store refuses as older than the last one are counted in /info also when the watch is off.
func TestE2E_FlagSourcesConfigMapStaleReadsWithoutWatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		api, _, harness := newKubeMemWith(t, "    watch: false\n", func(api *kubefake.Server) {
			api.SetVersion("flags", "sets", 50)
		}, nil)
		harness.awaitFirstPull(t)

		// the API server answers an older version of the same ConfigMap
		api.SetVersion("flags", "sets", 40)
		harness.poll(t)

		watches := harness.core.Status().KubernetesWatches
		require.Len(t, watches, 1)
		assert.Equal(t, configmapstore.WatchOff, watches[0].Watch.State)
		assert.Positive(t, watches[0].Watch.StaleReads, "the refused reads are counted")
		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)
	})
}
