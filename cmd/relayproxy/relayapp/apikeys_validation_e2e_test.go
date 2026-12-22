package relayapp_test

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	msgE2EPublicSet = "flag data: flag set is served without an API key (public)"
	msgE2ENotUsable = "flag data: a flag set file is not usable"
)

type e2eLogRecord struct {
	Level   string `json:"level"`
	Msg     string `json:"msg"`
	File    string `json:"file"`
	FlagSet string `json:"flagSet"`
	Reason  string `json:"reason"`
}

func e2eLogsFor(t *testing.T, raw, msg string) []e2eLogRecord {
	t.Helper()

	var out []e2eLogRecord

	for line := range strings.SplitSeq(raw, "\n") {
		if line == "" || !strings.Contains(line, `"msg":"`+msg+`"`) {
			continue
		}

		var rec e2eLogRecord
		require.NoError(t, json.Unmarshal([]byte(line), &rec, jsonkit.Lenient()))
		out = append(out, rec)
	}

	return out
}

func TestE2E_RelayRefusesInvalidOrImplicitPublicFlagSets(t *testing.T) {
	t.Parallel()

	const (
		canary       = "canary-e2e-val"
		reasonNoKeys = "flag set has no API keys"
		reasonNull   = "apiKeys must not contain a null entry"
	)

	tests := []struct {
		name       string
		badSet     string
		wantReason string
	}{
		{
			name:       "tilde null",
			badSet:     "name: bad\napiKeys: [~]\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: reasonNull,
		},
		{
			name:       "bare dash null",
			badSet:     "name: bad\napiKeys:\n  -\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: reasonNull,
		},
		{
			name:       "empty string",
			badSet:     "name: bad\napiKeys: [\"\"]\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: "apiKeys must not contain an empty key",
		},
		{
			name:       "absent apiKeys",
			badSet:     "name: bad\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: reasonNoKeys,
		},
		{
			name:       "null apiKeys",
			badSet:     "name: bad\napiKeys: null\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: reasonNoKeys,
		},
		{
			name:       "empty list apiKeys",
			badSet:     "name: bad\napiKeys: []\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: reasonNoKeys,
		},
		{
			name:       "public true with apiKeys",
			badSet:     "name: bad\npublic: true\napiKeys: [" + canary + "]\nflags:\n  - {key: flags/bad.yaml}\n",
			wantReason: "public: true cannot be combined with apiKeys",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{
				direct: func(s *store) {
					s.put("flags/"+flagsObject+".yaml", []byte(flagYAML(1)))
					s.put("flags/bad.yaml", []byte(flagYAML(9)))
					s.put("flagsets/"+tenantSet+".yaml", []byte(httpTenantSet))
					s.put("flagsets/bad.yaml", []byte(tt.badSet))
				},
			})
			rig.awaitFirstPull()

			// Valid keyed set still serves.
			status, val := rig.evaluate(tenantKey)
			assert.Equal(t, http.StatusOK, status)
			assert.InDelta(t, float64(1), val, 0)

			// Refused set is never public and never accepts empty key.
			anonStatus, _ := doRequest(t, http.MethodPost, rig.url+evalPath,
				`{"context":{"targetingKey":"u"}}`, http.Header{headerContentType: {mimeJSON}})
			assert.Equal(t, http.StatusUnauthorized, anonStatus)

			emptyKeyStatus, _ := rig.evaluate("")
			assert.Equal(t, http.StatusUnauthorized, emptyKeyStatus)

			// /readyz reports degraded (HTTP 200).
			readyStatus, readyBody := get(t, rig.opsURL+readyPath, nil)
			assert.Equal(t, http.StatusOK, readyStatus)
			assert.JSONEq(t, `{"ready":true,"state":"degraded"}`, readyBody)

			// /info reports invalid[] and uncapped invalidCount.
			infoStatus, infoBody := get(t, rig.opsURL+"/info", nil)
			require.Equal(t, http.StatusOK, infoStatus)

			var info model.InfoResponse
			require.NoError(t, json.Unmarshal([]byte(infoBody), &info, jsonkit.Lenient()))
			require.NotNil(t, info.Config)
			require.NotNil(t, info.Config.FlagSources)
			assert.Equal(t, 1, info.Config.FlagSources.InvalidCount)
			require.Len(t, info.Config.FlagSources.Invalid, 1)
			assert.Equal(t, connName+"/flagsets/bad.yaml", info.Config.FlagSources.Invalid[0].File)
			assert.Contains(t, info.Config.FlagSources.Invalid[0].Reason, tt.wantReason)
			assert.NotContains(t, infoBody, canary)

			// Prometheus metric reports 1 invalid file.
			metricsStatus, metricsBody := get(t, rig.opsURL+"/metrics", nil)
			require.Equal(t, http.StatusOK, metricsStatus)
			assert.Contains(t, metricsBody, "semaphore_flagsource_invalid_files 1\n")

			// ERROR log names the file and reason with zero key leaked.
			logs := rig.stderr.String()
			assert.NotContains(t, logs, canary)

			recs := e2eLogsFor(t, logs, msgE2ENotUsable)
			require.Len(t, recs, 1)
			assert.Equal(t, "error", recs[0].Level)
			assert.Equal(t, connName+"/flagsets/bad.yaml", recs[0].File)
			assert.Contains(t, recs[0].Reason, tt.wantReason)
		})
	}
}

func TestE2E_RelayExplicitPublicAndBootstrapDefaultWarn(t *testing.T) {
	t.Parallel()

	t.Run("explicit public flag set file serves 200 and warns at start and reload", func(t *testing.T) {
		t.Parallel()

		rig := startRelay(t, &rigOptions{
			direct: func(s *store) {
				s.put("flags/open.yaml", []byte(flagYAML(1)))
				s.put("flagsets/open.yaml", []byte("name: open\npublic: true\nflags:\n  - {key: flags/open.yaml}\n"))
			},
		})
		rig.awaitFirstPull()

		status, body := doRequest(t, http.MethodPost, rig.url+evalPath,
			`{"context":{"targetingKey":"u"}}`, http.Header{headerContentType: {mimeJSON}})
		assert.Equal(t, http.StatusOK, status)
		assert.Contains(t, body, `"value":1`)

		readyStatus, readyBody := get(t, rig.opsURL+readyPath, nil)
		assert.Equal(t, http.StatusOK, readyStatus)
		assert.JSONEq(t, `{"ready":true,"state":"serving"}`, readyBody)

		recs := e2eLogsFor(t, rig.stderr.String(), msgE2EPublicSet)
		require.Len(t, recs, 1)
		assert.Equal(t, "warn", recs[0].Level)
		assert.Equal(t, connName+"/flagsets/open.yaml", recs[0].File)
		assert.Equal(t, "open", recs[0].FlagSet)

		// Reload with changed flag file emits WARN again.
		rig.store.gen = 2
		rig.store.put("flags/open.yaml", []byte(flagYAML(2)))
		rig.poll()

		// notePublic logs right after dispatchApply publishes the new generation.
		require.Eventually(t, func() bool {
			return strings.Count(rig.stderr.String(), `"msg":"`+msgE2EPublicSet+`"`) == 2
		}, waitBound, 5*time.Millisecond, rig.stderr.String())

		recs = e2eLogsFor(t, rig.stderr.String(), msgE2EPublicSet)
		require.Len(t, recs, 2)
		assert.Equal(t, "warn", recs[1].Level)
		assert.Equal(t, "open", recs[1].FlagSet)
	})

	t.Run("bootstrap flags section stays public without apiKeys and warns", func(t *testing.T) {
		t.Parallel()

		rig := startRelay(t, &rigOptions{
			plain: "flags:\n  sources:\n    - {connection: " + connName + ", key: flags/default.yaml}\n",
			direct: func(s *store) {
				s.put("flags/default.yaml", []byte(flagYAML(5)))
			},
		})
		rig.awaitFirstPull()

		status, body := doRequest(t, http.MethodPost, rig.url+evalPath,
			`{"context":{"targetingKey":"u"}}`, http.Header{headerContentType: {mimeJSON}})
		assert.Equal(t, http.StatusOK, status)
		assert.Contains(t, body, `"value":5`)

		readyStatus, readyBody := get(t, rig.opsURL+readyPath, nil)
		assert.Equal(t, http.StatusOK, readyStatus)
		assert.JSONEq(t, `{"ready":true,"state":"serving"}`, readyBody)

		recs := e2eLogsFor(t, rig.stderr.String(), msgE2EPublicSet)
		require.Len(t, recs, 1)
		assert.Equal(t, "warn", recs[0].Level)
		assert.Equal(t, "default", recs[0].FlagSet)
	})
}
