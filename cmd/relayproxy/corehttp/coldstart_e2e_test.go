package corehttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// A cold start finds no flag set file: the relay is up and ready with nothing to serve (every key is refused), and
// serves as soon as a flag set file appears.
func TestProbes_ColdStartThenFlagSets(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cold: true})

	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	rig.wantProbe(t, "/startupz", http.StatusOK, `{"ready":true}`)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyEmpty)
	rig.wantProbe(t, "/health", http.StatusOK, `{"initialized":true}`)

	// passes over an empty store change nothing
	rig.tick(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyEmpty)

	rig.publish(t)
	rig.poll(t)

	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
}

// A bootstrap file with no admin keys equals the empty runtime, so its round swaps nothing; the probes still answer,
// and the engine holds no snapshot.
func TestProbes_ColdStartWithoutAdminKeys(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cold: true, noAdminKeys: true})

	rig.wantProbe(t, "/startupz", http.StatusOK, `{"ready":true}`)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyEmpty)
}

// An invalid flag refuses the whole flag file it is in: nothing of the file is served, the flag set that names it
// keeps its last good version, the flag set file is counted as not usable, and the counters of rejected flags (which
// count a flag that a running engine refuses) stay at zero.
func TestNewConfigCollector_InvalidFlagRefusesItsFile(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	rig := newV2With(t, &v2Options{cold: true, logger: newTestLogger(logs)})

	rig.sets = []controlplane.FlagSet{
		{Name: setName, Sources: []string{flagsObject, flagsB}, APIKeys: []string{tenantKey}},
	}
	rig.flags[flagsB] = []byte(flagsWithBad)
	rig.write(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	_, err := rig.core.Refresh(ctx)
	require.NoError(t, err)

	want := fmt.Sprintf(`
%s
# TYPE semaphore_flag_rejected_total counter
semaphore_flag_rejected_total{reason="dropped"} 0
semaphore_flag_rejected_total{reason="kept"} 0
%s
# TYPE semaphore_flags_rejected gauge
semaphore_flags_rejected{reason="dropped"} 0
semaphore_flags_rejected{reason="kept"} 0
`, helpRejected, helpPresent)

	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(want), "semaphore_flag_rejected_total", "semaphore_flags_rejected",
	), "no flag reaches the engine to be rejected there")

	status := rig.core.Status().FlagSources.Data
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].Reason, "flag")

	for _, secret := range []string{tenantKey, adminKey} {
		assert.NotContains(t, logs.all(), secret)
	}
}

// Two flag set files that claim one API key at a start are both refused, and /info and the metric say so: the claim,
// the two files, and no key.
func TestInfo_ContestedClaimsAreListed(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cold: true})
	rig.sets = []controlplane.FlagSet{
		{Name: "one", Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
		{Name: "two", Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
	}
	rig.write(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	_, err := rig.core.Refresh(ctx)
	require.NoError(t, err)

	info := configInfoOf(t, rig.url).Config.FlagSources
	require.NotNil(t, info)
	require.Len(t, info.Contested, 1)
	assert.Equal(t, []string{connName + "/flagsets/one.yaml", connName + "/flagsets/two.yaml"}, info.Contested[0].Files)
	assert.Contains(t, info.Contested[0].Reason, "none of them held it before")

	raw, err := json.Marshal(info)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), tenantKey, "an API key is never in /info")

	want := `
# HELP semaphore_flagsource_contested_claims ` + helpContested + `
# TYPE semaphore_flagsource_contested_claims gauge
semaphore_flagsource_contested_claims 1
`
	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(want), "semaphore_flagsource_contested_claims"))
}

const helpContested = "Names, API keys and public flag keys that several flag set files of one source claim and none served " +
	"before: none of " +
	"those files is served for it; the files are in /info and in the log at level ERROR."
