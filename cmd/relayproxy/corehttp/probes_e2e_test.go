package corehttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	bodyServing = `{"ready":true,"state":"serving"}`
	bodyWaiting = `{"ready":false,"reason":"waiting-for-flag-sets"}`
)

// probe asks an endpoint of the server and returns the status and the body.
func (rig *v2) probe(tb testing.TB, path string) (int, string) {
	tb.Helper()

	code, _, body := do(tb, http.MethodGet, rig.opsURL+path, "", nil)

	return code, strings.TrimSpace(string(body))
}

// tick lets the reader do one round, and waits for it to end.
func (rig *v2) tick(tb testing.TB) {
	tb.Helper()

	select {
	case rig.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(tb, "the reader is not waiting for a tick")
	}

	rig.settle(tb)
}

func (rig *v2) wantProbe(tb testing.TB, path string, wantCode int, wantBody string) {
	tb.Helper()

	code, body := rig.probe(tb, path)
	assert.Equal(tb, wantCode, code, path)
	assert.JSONEq(tb, wantBody, body, path)
}

func TestProbes_OutageAfterGoodLoadNeverUnready(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	require.NoError(t, os.Rename(rig.dir, rig.dir+".gone"))

	for range 25 {
		rig.tick(t)
		rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
		rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	}

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info))
	require.NotNil(t, info.Config)
	assert.Equal(t, uint64(1), info.Config.Generation)
	assert.NotNil(t, info.Config.Staleness.LastConfirmed)
}

func TestProbes_ShutdownIsFirst(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	rig.ready.BeginShutdown()

	// the listener still answers, and the probe says why not to send traffic
	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"shutting-down"}`)
	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	rig.wantProbe(t, "/health", http.StatusOK, `{"initialized":true}`)
}

func TestProbes_CoreShutdownMakesReadyzUnready(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, rig.core.Shutdown(ctx))
	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"shutting-down"}`)
}

func TestProbes_CacheDirRestoreWithStoreDownIsReady(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "state")
	first := newV2With(t, &v2Options{cacheDir: cacheDir})
	first.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	// Shutdown writes the last snapshot before it returns
	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, first.core.Shutdown(ctx))

	if os.Geteuid() == 0 || runtime.GOOS == "windows" {
		t.Skip("a store directory that can not be read needs a user without the right to read it")
	}

	// the store is down for the second start: its directory can not be read, so every pass fails (an empty store is not a
	// store that is down: its first pass is an empty generation that replaces the restored one)
	second := newV2With(t, &v2Options{
		cacheDir: cacheDir, cold: true, down: true, dir: filepath.Join(t.TempDir(), "down"),
	})
	second.awaitGeneration(t, 1)
	second.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
	assert.Equal(t, cachestate.RestoreRestored, second.core.Status().Source.State.Restore)
	assert.Equal(t, uint64(1), second.core.Status().Source.Runtime.Generation)
}

func TestInfo_CompatAndZeroFlagSets(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.sets, rig.flags = nil, map[string][]byte{}
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	rig.wantProbe(t, "/readyz", http.StatusOK, `{"ready":true,"state":"empty"}`)

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(body, &raw))
	assert.Contains(t, raw, "cacheRefresh")
	assert.Contains(t, raw, "config")
}

// TestInfo_Degraded pins /info after a bad object and a withdrawn flag set, and that no key is in it.
func TestInfo_Degraded(t *testing.T) {
	t.Parallel()

	// a cold start: the bootstrap round ends alone before the first manifest. On a warm start the engine could take the
	// file and the first manifest in one round (it is latest-wins), and the fixture count of applied rounds would be
	// 3 or 4 depending on the scheduling.
	rig := newV2With(t, &v2Options{cold: true})
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	rig.flags["flags-bad"] = []byte(flagsYAML)
	rig.sets = []controlplane.FlagSet{
		{Name: "tenant", Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
		{Name: "shaky", Sources: []string{"flags-bad"}, APIKeys: []string{"shaky-key"}},
		{Name: "gone", Sources: []string{flagsObject}, APIKeys: []string{"gone-key"}},
	}
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	// generation 3: an object that no longer parses, and a flag set whose file was removed
	rig.flags["flags-bad"] = []byte("not: [valid")
	rig.sets = rig.sets[:2]
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	// the flag file that no longer parses keeps its last good version: the flag set serves, and /info names the file
	rig.wantProbe(t, "/readyz", http.StatusOK, `{"ready":true,"state":"serving"}`)

	_, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)

	for _, secret := range []string{tenantKey, "shaky-key", "gone-key", adminKey} {
		assert.NotContains(t, string(body), secret)
	}

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info))
	require.NotNil(t, info.Config)

	// the dates come from the clocks of the stores: the fixture pins the rest
	info.LatestCacheRefresh, info.Flagsets = nil, nil
	info.Config.Staleness = model.StalenessInfo{}

	got, err := json.MarshalIndent(info, "", "  ")
	require.NoError(t, err)

	fixture.Assert(t, fixturesFS, "info_degraded.json", append(got, '\n'))
}

var errVeto = errors.New("vetoed by the test")

// TestMetricsAndInfo_AfterScriptedReloads scripts three applied rounds and one rejected, and pins every series.
func TestMetricsAndInfo_AfterScriptedReloads(t *testing.T) {
	t.Parallel()

	// a cold start: the bootstrap round ends alone before the first manifest. On a warm start the engine could take the
	// file and the first manifest in one round (it is latest-wins), and the count of applied rounds below would be
	// 2 or 3 depending on the scheduling.
	rig := newV2With(t, &v2Options{cold: true, beforeSwap: func(candidate *flagruntime.Runtime) error {
		if candidate.Generation == 3 {
			return errVeto
		}

		return nil
	}})
	// the first pass of a store without files is generation 1, empty: the bootstrap round and that one are applied
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, 2)

	// a generation moves only with content: the next one changes a flag, and the test vetoes it
	rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML)
	rig.publish(t)
	rig.tick(t)
	rig.awaitRejected(t, 3)

	now := float64(clock.Now().UnixNano()) / 1e9
	want := fmt.Sprintf(`
# HELP semaphore_config_age_seconds Seconds since the last pass over the flag set files ended.
# TYPE semaphore_config_age_seconds gauge
semaphore_config_age_seconds 0
# HELP semaphore_config_generation Config generation by layer: applied (served) and received (handed to the engine).
# TYPE semaphore_config_generation gauge
semaphore_config_generation{layer="applied"} 2
semaphore_config_generation{layer="received"} 3
# HELP semaphore_config_last_success_timestamp_seconds Unix time of the last applied round; 0 when none.
# TYPE semaphore_config_last_success_timestamp_seconds gauge
semaphore_config_last_success_timestamp_seconds %v
# HELP semaphore_config_pending_restart Settings that changed in the bootstrap file and need a restart.
# TYPE semaphore_config_pending_restart gauge
semaphore_config_pending_restart 0
# HELP semaphore_config_reload_total Reconcile rounds by result: applied, rejected, ignored.
# TYPE semaphore_config_reload_total counter
semaphore_config_reload_total{result="applied"} 3
semaphore_config_reload_total{result="ignored"} 0
semaphore_config_reload_total{result="rejected"} 1
# HELP semaphore_config_snapshot Local counter of the swaps of the runtime.
# TYPE semaphore_config_snapshot gauge
semaphore_config_snapshot 3
# HELP semaphore_resource_count Resources by kind (flagset, object, dynamicSegment, unresolvedSegment) and state.
# TYPE semaphore_resource_count gauge
semaphore_resource_count{kind="dynamicSegment",state="rejected"} 0
semaphore_resource_count{kind="dynamicSegment",state="valid"} 0
semaphore_resource_count{kind="unresolvedSegment",state="unresolved"} 0
semaphore_resource_count{kind="flagset",state="degraded"} 0
semaphore_resource_count{kind="flagset",state="pending"} 0
semaphore_resource_count{kind="flagset",state="ready"} 1
semaphore_resource_count{kind="object",state="invalid"} 0
semaphore_resource_count{kind="object",state="missing"} 0
semaphore_resource_count{kind="object",state="ok"} 2
semaphore_resource_count{kind="object",state="pending"} 0
semaphore_resource_count{kind="object",state="stale"} 0
`, now)

	require.NoError(t, testutil.GatherAndCompare(rig.metrics.Registry, strings.NewReader(want),
		"semaphore_config_age_seconds", "semaphore_config_generation",
		"semaphore_config_last_success_timestamp_seconds", "semaphore_config_pending_restart",
		"semaphore_config_reload_total", "semaphore_config_snapshot", "semaphore_resource_count",
		"semaphore_resource_status"))

	_, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info))
	require.NotNil(t, info.Config)
	require.NotNil(t, info.Config.LastRejected)

	rejectedAt := clock.Now().UTC()
	assert.Equal(t, model.ReloadInfo{
		At: &rejectedAt, Outcome: "rejected", Code: flagruntime.CodeVetoed, Generation: 3,
	}, *info.Config.LastRejected)
	assert.Equal(t, map[string]uint64{"applied": 3, "rejected": 1, "ignored": 0}, info.Config.Reloads)
	assert.Equal(t, uint64(2), info.Config.Generation)
	assert.Equal(t, "rejected", info.Config.LastReload.Outcome)
	assert.Equal(t, uint64(2), info.Config.LastApplied.Generation)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
}
