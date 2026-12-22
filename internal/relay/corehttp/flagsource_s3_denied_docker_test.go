//go:build docker

package corehttp_test

import (
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	deniedKey     = "denied-set-key"
	deniedFlag    = "denied-flag"
	deniedSetFile = "name: remote\napiKeys: [" + deniedKey + "]\nflags:\n  - {key: flags/remote.yaml}\n"
	deniedFlagDoc = deniedFlag + ":\n  variations: {v: 7}\n  defaultRule: {variation: v}\n"
)

// awaitHealthySetServed waits, within the wait bound, until /info lists the flag set of the healthy source: the failed
// read of the refused source can be in the status before the healthy source has handed over its flag set.
func awaitHealthySetServed(t *testing.T, rig *v2) {
	t.Helper()

	deadline := time.NewTimer(waitBound)
	defer deadline.Stop()

	ticks, stopTicks := poller.NewTicker(poll)
	defer stopTicks()

	for {
		if slices.Contains(slices.Collect(maps.Keys(configInfoOf(t, rig.opsURL).Flagsets)), setName) {
			return
		}

		select {
		case <-ticks:
		case <-deadline.C:
			require.FailNow(t, "the flag set of the healthy source is not served")
		case <-t.Context().Done():
			require.FailNow(t, "the test ended before the healthy flag set was served")
		}
	}
}

// readyAfterRefusal reports whether the refused source has loaded and the relay is ready.
func readyAfterRefusal(t *testing.T, rig *v2) bool {
	t.Helper()

	data := rig.core.Status().FlagSources.Data
	if len(data.Incomplete) != 0 || len(data.Unread) != 0 || data.PassesSeen < data.Passes ||
		rig.core.Status().Source.Runtime.Generation < 2 {
		return false
	}

	status, _, _ := do(t, http.MethodGet, rig.url+"/readyz", "", nil)

	return status == http.StatusOK
}

// tickUntilRecovered sends ticks until the refused source has loaded, within the wait bound. Two sources, two loops,
// one shared release channel that names no lane: the healthy lane can take a tick that the refused lane needs, so a
// fixed number of ticks is not enough. Each tick waits for the round it started to end, so the scheduler never holds
// more entries than a loop can hand over.
func tickUntilRecovered(t *testing.T, rig *v2) {
	t.Helper()

	deadline := time.After(waitBound)

	for !readyAfterRefusal(t, rig) {
		select {
		case rig.sched.release <- struct{}{}:
		case <-deadline:
			require.FailNow(t, "the pass after the refusal ended did not load the flag set")
		case <-t.Context().Done():
			require.FailNow(t, "the test ended before the flag set was loaded")
		}

		select {
		case <-rig.sched.entered:
		case <-deadline:
			require.FailNow(t, "the pass after the refusal ended did not load the flag set")
		case <-t.Context().Done():
			require.FailNow(t, "the test ended before the flag set was loaded")
		}
	}
}

// evalDenied evaluates the flag of the set on the S3 source with the key of that set.
func evalDenied(t *testing.T, rig *v2) int {
	t.Helper()

	code, _, _ := do(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/"+deniedFlag,
		`{"context":{"targetingKey":"u"}}`, keyHeader(deniedKey))

	return code
}

// A second flag source is an S3 bucket whose credentials are refused from the start, next to a healthy source: the
// answers of the routes of the relay over HTTP. The healthy source serves its flag set at once; /readyz is 503
// (flag-source-unread) on both listeners until every source has been read once, /livez, /startupz and /health are 200,
// /info names the source that could not be read and lists the flag set of the healthy source; the flag set of the
// refused source answers 401 (unknown key). When the refusal ends the next pass loads it: /readyz is 200 serving,
// /info lists no incomplete source and the flag is answered.
func TestProbes_S3SourceDeniedFromTheStartThenAccepted(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "denied")

	srv.PutObject(t, bucket, "flagsets/remote.yaml", []byte(deniedSetFile))
	srv.PutObject(t, bucket, "flags/remote.yaml", []byte(deniedFlagDoc))

	wire := gopherstack.StartDenyProxy(t, srv.Endpoint, "AccessDenied")
	wire.Deny()

	accessKey, secretKey := gopherstack.DistinctCredentials(t)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	env := map[string]string{"AK": accessKey, "SK": secretKey}
	secrets := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		value, ok := env[name]

		return value, ok
	}}

	rig := newV2With(t, &v2Options{
		parseSecrets: secrets, secrets: secrets, logger: logger,
		connections: "  remote:\n    type: s3\n    endpoint: " + wire.URL + "\n    region: " + gopherstack.Region +
			"\n    bucket: " + bucket + "\n    pathStyle: true\n    credentials:\n      type: static\n" +
			"      accessKeyId: {fromEnv: AK}\n      secretAccessKey: {fromEnv: SK}\n",
		moreSources: "    - {connection: remote, prefix: flagsets/}\n",
	})

	const notReady = `{"ready":false,"reason":"flag-source-unread"}`

	require.Eventually(t, func() bool {
		return len(rig.core.Status().FlagSources.Data.Unread) > 0
	}, waitBound, poll, "the failed first read is not in the status")

	awaitHealthySetServed(t, rig)

	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, notReady)
	rig.wantProbe(t, "/startupz", http.StatusOK, `{"ready":true}`)
	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	rig.wantProbe(t, "/health", http.StatusOK, `{"initialized":true}`)

	code, _, body := do(t, http.MethodGet, rig.url+"/readyz", "", nil)
	assert.Equal(t, http.StatusServiceUnavailable, code, "/readyz of the main listener")
	assert.JSONEq(t, notReady, string(body))

	info := configInfoOf(t, rig.opsURL)
	require.NotNil(t, info.Config.FlagSources)
	require.Len(t, info.Config.FlagSources.IncompleteSources, 1)
	assert.Equal(t, "remote/flagsets/", info.Config.FlagSources.IncompleteSources[0].Source)
	assert.Equal(t, "unavailable", info.Config.FlagSources.IncompleteSources[0].Reason)
	assert.Contains(t, info.Flagsets, setName, "the flag set of the healthy source is served")
	assert.NotContains(t, info.Flagsets, "remote")

	assert.Equal(t, http.StatusUnauthorized, evalDenied(t, rig), "the flag set of the refused source is not served")

	wire.Allow()

	tickUntilRecovered(t, rig)

	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	info = configInfoOf(t, rig.opsURL)
	assert.Empty(t, info.Config.FlagSources.IncompleteSources)
	assert.Contains(t, info.Flagsets, "remote")
	assert.Contains(t, info.Flagsets, setName)
	assert.Equal(t, http.StatusOK, evalDenied(t, rig), "the flag set of the source is served after the refusal ended")

	// the log of the whole run, refused and recovered, holds no credential and no part of one
	assert.NotZero(t, logs.Len(), "the relay logged nothing: the check would pass for nothing")
	gopherstack.AssertNoCredentialIn(t, logs.Dump(), "the log", accessKey, secretKey)
}
