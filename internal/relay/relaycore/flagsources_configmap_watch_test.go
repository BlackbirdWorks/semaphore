package relaycore_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// flagKey and setKey are the data keys of the flag file and the flag set file of the rows.
const (
	flagKey = "flags/a.yaml"
	setKey  = "flagsets/one.yaml"
)

// The watch of a kubernetesConfigMap connection asks the change source for a pass at once: a change of the ConfigMap is
// served without a tick of the reader. With the watch off, or refused by the API server, the change waits for the poll
// and the flags stay served.
func TestE2E_FlagSourcesConfigMapWatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange   func(*kubefake.Server)
		name      string
		conn      string
		wantState string
		wantTick  bool
		wantNone  bool
	}{
		{name: "the watch is on by default", wantState: configmapstore.WatchWatching},
		{name: "the watch is off", conn: "    watch: false\n", wantTick: true, wantNone: true},
		{
			name: "the API server refuses the watch", arrange: func(api *kubefake.Server) { api.FailWatch(403) },
			wantState: configmapstore.WatchPollingOnly, wantTick: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api := kubefake.New()
			api.Create("flags", "sets", map[string]string{
				flagKey: string(flagsYAML(1)), setKey: setFileOne,
			})

			if tt.arrange != nil {
				tt.arrange(api)
			}

			srv := httptest.NewServer(api)
			t.Cleanup(srv.Close)

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{hookEnv: hookURL})
			deps, harness := newDeps(t, opts)

			doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
				"    configMap: sets\n    endpoint: " + srv.URL + "\n" + tt.conn +
				flagTail(httpSources("kube", setKey), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			first := harness.awaitFirstPull(t)

			if tt.wantNone {
				watches := harness.core.Status().KubernetesWatches
				require.Len(t, watches, 1)
				assert.Equal(t, configmapstore.WatchOff, watches[0].Watch.State, "no watch is run: it says so")
				assert.Zero(t, api.Watches())
			} else {
				require.Eventually(t, func() bool {
					watches := harness.core.Status().KubernetesWatches

					return len(watches) == 1 && watches[0].Watch.State == tt.wantState
				}, waitBound, time.Millisecond)

				assert.Equal(t, "kube", harness.core.Status().KubernetesWatches[0].Connection)
			}

			if tt.wantState == configmapstore.WatchWatching {
				<-api.WatchOpened()
			}

			api.SetKey("flags", "sets", flagKey, flagsYAML(10))

			if tt.wantTick {
				harness.poll(t)
			}

			harness.awaitGeneration(t, first+1)

			got, route := harness.value("key-one")
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.EqualValues(t, 10, got)

			if !tt.wantTick {
				status := harness.core.Status().KubernetesWatches
				require.Len(t, status, 1)
				assert.Positive(t, status[0].Watch.Events, "the watch asked for the pass")
			}
		})
	}
}

// With the watch on, an outage of the API server keeps the flags, says its piece once in the log (the watch once, the
// poll once), and the watch is back by itself when the server is.
func TestE2E_FlagSourcesConfigMapWatchOutage(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create("flags", "sets", map[string]string{flagKey: string(flagsYAML(1)), setKey: setFileOne})

	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	deps.Logger = logger

	doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
		"    configMap: sets\n    endpoint: " + srv.URL + "\n" + flagTail(httpSources("kube", setKey), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	first := harness.awaitFirstPull(t)

	<-api.WatchOpened()

	// the API server goes away, and the stream that was open ends
	api.Fail(http.StatusServiceUnavailable)
	api.CloseWatches()

	require.Eventually(t, func() bool {
		watches := harness.core.Status().KubernetesWatches

		return len(watches) == 1 && watches[0].Watch.State == configmapstore.WatchRetrying
	}, waitBound, time.Millisecond)

	for range 3 {
		harness.poll(t)
	}

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route, "the flags are kept")
	assert.EqualValues(t, 1, got)

	watchWarnings := logs.FilterMessageSnippet("the ConfigMap watch is not available").All()
	assert.Len(t, watchWarnings, 1, "the watch says it once")
	assert.Len(t, logs.FilterMessageSnippet("the pass failed").All(), 1, "the poll says it once")
	assert.Equal(t, uint64(0), harness.core.Status().FlagSources.Data.Generation-first, "nothing changed")

	// back: the watch opens again by itself, and a change is served without a tick
	api.Fail(0)

	require.Eventually(t, func() bool {
		watches := harness.core.Status().KubernetesWatches

		return len(watches) == 1 && watches[0].Watch.State == configmapstore.WatchWatching
	}, waitBound, time.Millisecond)

	<-api.WatchOpened()
	api.SetKey("flags", "sets", flagKey, flagsYAML(7))

	// the lanes are in their backoff after the failed passes: a notification never makes them ask a store that was
	// failing, so the change is read at the next scheduled pass
	harness.poll(t)
	harness.awaitGeneration(t, first+1)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 7, got)
}

// A kubeconfig that turns the check of the certificate off is said at the start, and /info has the flag.
func TestE2E_FlagSourcesConfigMapInsecureKubeconfig(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create("flags", "sets", map[string]string{flagKey: string(flagsYAML(1)), setKey: setFileOne})

	srv := httptest.NewTLSServer(api)
	t.Cleanup(srv.Close)

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	text := "apiVersion: v1\nkind: Config\ncurrent-context: c\nclusters:\n- name: c\n  cluster:\n    server: " + srv.URL +
		"\n    insecure-skip-tls-verify: true\nusers:\n- name: u\n  user: {token: t}\n" +
		"contexts:\n- name: c\n  context: {cluster: c, user: u}\n"
	require.NoError(t, os.WriteFile(kubeconfig, []byte(text), 0o600))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	deps.Logger = logger

	doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
		"    configMap: sets\n    kubeconfig: " + kubeconfig + "\n    watch: false\n" +
		flagTail(httpSources("kube", setKey), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitFirstPull(t)

	warned := logs.FilterMessageSnippet("skips the verification").All()
	require.Len(t, warned, 1)
	assert.Equal(t, "kube", warned[0].ContextMap()["connection"])

	watches := harness.core.Status().KubernetesWatches
	require.Len(t, watches, 1)
	assert.True(t, watches[0].InsecureTLS)
}

// A served ConfigMap that goes away, or a data key that goes from it, never takes the flags with it: they stay served
// from memory. The ConfigMap itself being missing is a failure of the source (the container: logged, shown in the
// status, recovered when it is back); the data key missing from a ConfigMap that is there is a problem of that flag set
// file (kept previous, as for every flag set file named by its key).
func TestE2E_FlagSourcesConfigMapDeletion(t *testing.T) {
	t.Parallel()

	tests := []struct {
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

	for _, tt := range tests {
		for _, watch := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, watch %t", tt.name, watch), func(t *testing.T) {
				t.Parallel()

				api := kubefake.New()
				api.Create("flags", "sets", map[string]string{flagKey: string(flagsYAML(1)), setKey: setFileOne})

				srv := httptest.NewServer(api)
				t.Cleanup(srv.Close)

				hookURL, _ := hookServer(t)
				opts := secretOptions(map[string]string{hookEnv: hookURL})
				deps, harness := newDeps(t, opts)

				doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
					"    configMap: sets\n    endpoint: " + srv.URL + "\n    watch: " + strconv.FormatBool(watch) + "\n" +
					flagTail(httpSources("kube", setKey), "")

				harness.start(t, parse(t, doc, opts), deps)
				harness.settle(t)
				harness.awaitFirstPull(t)

				if watch {
					<-api.WatchOpened()
				}

				tt.remove(api)

				if watch {
					require.Eventually(
						t,
						func() bool { return problemOf(harness, tt.wantContainer) },
						waitBound,
						time.Millisecond,
					)
				} else {
					harness.poll(t)
				}

				got, route := harness.value("key-one")
				assert.Equal(t, flagruntime.RouteFlagSet, route, "the flags stay served")
				assert.EqualValues(t, 1, got)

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

				require.Eventually(t, func() bool {
					recovered := harness.core.Status().FlagSources

					return recovered.Source.LastError == "" && len(recovered.Data.Invalid) == 0
				}, waitBound, time.Millisecond)
			})
		}
	}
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

	api := kubefake.New()
	api.Create("flags", "sets", map[string]string{flagKey: string(flagsYAML(1)), setKey: setFileOne})
	api.SetVersion("flags", "sets", 50)

	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  kube:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
		"    configMap: sets\n    endpoint: " + srv.URL + "\n    watch: false\n" +
		flagTail(httpSources("kube", setKey), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitFirstPull(t)

	// the API server answers an older version of the same ConfigMap
	api.SetVersion("flags", "sets", 40)
	harness.poll(t)

	watches := harness.core.Status().KubernetesWatches
	require.Len(t, watches, 1)
	assert.Equal(t, configmapstore.WatchOff, watches[0].Watch.State)
	assert.Positive(t, watches[0].Watch.StaleReads, "the refused reads are counted")

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)
}
