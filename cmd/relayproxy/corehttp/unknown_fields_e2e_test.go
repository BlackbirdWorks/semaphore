package corehttp_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// Unknown fields of the flag files and of the segments files are counted per kind: /info shows the count and bounded
// paths (never a value), the gauge exports every kind, the log says it once per kind when the count changes, and a file
// that is clean again clears all three.
func TestE2E_UnknownFieldsInFlagAndSegmentFiles(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	rig := newV2With(t, &v2Options{cold: true, logger: newTestLogger(logs)})

	const secretValue = "secret-value-never-logged"

	flagWithExtra := "bool-flag:\n  futureFlag: " + secretValue + "\n" +
		"  variations: {enabled: true, disabled: false}\n" +
		"  defaultRule: {extraRule: 1, name: default, variation: enabled}\n"
	rig.flags[flagsObject] = []byte(flagWithExtra)
	rig.segments = map[string][]byte{
		"segs": []byte("apiVersion: semaphore/v1\nkind: Segments\nextraSeg: true\n" +
			"segments:\n  - name: beta\n    members: [u1]\n"),
	}
	rig.sets = []controlplane.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{"segs"}, APIKeys: []string{tenantKey},
	}}
	rig.publish(t)
	rig.poll(t)

	// the flags still evaluate
	code, _, evalBody := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag",
		`{"context":{"targetingKey":"u"}}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code)
	assert.Contains(t, string(evalBody), `"value":true`)

	unknown := func() []model.UnknownFieldsInfo {
		code, _, body := do(t, http.MethodGet, rig.url+"/info", "", nil)
		require.Equal(t, http.StatusOK, code)
		assert.NotContains(t, string(body), secretValue)

		var info model.InfoResponse
		require.NoError(t, json.Unmarshal(body, &info))
		require.NotNil(t, info.Config)

		return info.Config.UnknownFields
	}

	got := unknown()
	require.Len(t, got, 2)
	assert.Equal(t, controlplane.KindFlags, got[0].Kind)
	assert.Equal(t, 2, got[0].Count)
	assert.Len(t, got[0].Fields, 2)
	assert.Equal(t, controlplane.KindSegments, got[1].Kind)
	assert.Equal(t, 1, got[1].Count)
	assert.Len(t, got[1].Fields, 1)

	helpUnknown := "# HELP semaphore_config_unknown_fields Unknown fields counted in flag files and segments files by " +
		"kind (flagSets, flags, segments).\n"
	wantMetrics := helpUnknown + `
# TYPE semaphore_config_unknown_fields gauge
semaphore_config_unknown_fields{kind="flagSets"} 0
semaphore_config_unknown_fields{kind="flags"} 2
semaphore_config_unknown_fields{kind="segments"} 1
`
	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(wantMetrics), "semaphore_config_unknown_fields",
	))

	logText := logs.all()
	assert.NotContains(t, logText, secretValue)
	assert.Equal(t, 2, strings.Count(logText, `msg="unknown fields in flag files and segments files"`))

	// a pass that finds the same files writes no more lines
	rig.refreshWithoutChange(t)
	assert.Equal(t, 2, strings.Count(logs.all(), `msg="unknown fields in flag files and segments files"`))

	// clean files clear /info, the gauge and write one cleared line per kind
	rig.flags[flagsObject] = []byte(flagsYAML)
	rig.segments = map[string][]byte{
		"segs": []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [u1]\n"),
	}
	rig.publish(t)
	rig.poll(t)

	assert.Empty(t, unknown())

	wantZero := helpUnknown + `
# TYPE semaphore_config_unknown_fields gauge
semaphore_config_unknown_fields{kind="flagSets"} 0
semaphore_config_unknown_fields{kind="flags"} 0
semaphore_config_unknown_fields{kind="segments"} 0
`
	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(wantZero), "semaphore_config_unknown_fields",
	))
	assert.Equal(t, 2, strings.Count(logs.all(), `msg="unknown fields cleared in flag files and segments files"`))
}
