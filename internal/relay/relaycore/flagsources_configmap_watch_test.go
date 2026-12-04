package relaycore_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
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
				"flags/a.yaml": string(flagsYAML(1)), "flagsets/one.yaml": setFileOne,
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
				flagTail(httpSources("kube", "flagsets/one.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			first := harness.awaitFirstPull(t)

			if tt.wantNone {
				assert.Empty(t, harness.core.Status().KubernetesWatches, "no watch is run, none is shown")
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

			api.SetKey("flags", "sets", "flags/a.yaml", flagsYAML(10))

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
