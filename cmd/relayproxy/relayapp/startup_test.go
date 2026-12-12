package relayapp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// flagSourcesOf reads the flag sources of /info.
func flagSourcesOf(t *testing.T, rig *relayRig) *model.FlagSourceInfo {
	t.Helper()

	status, body := get(t, rig.opsURL+"/info", nil)
	require.Equal(t, http.StatusOK, status)

	var info model.InfoResponse

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)
	require.NotNil(t, info.Config.FlagSources)

	return info.Config.FlagSources
}

// The relay starts while one of two http servers never answers: the flag set of the server that answers is served at
// once, an open change stream gets its state and its changes, /readyz says that the first pull is not complete, and
// /info names the server that has not answered. When that server answers, its flag set appears with no restart, the
// problem is gone and the relay is ready.
func TestE2E_RelayStartServesTheSourceThatAnswers(t *testing.T) {
	t.Parallel()

	control, other := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	remote, _ := httpRemote(t, control)

	otherSrv := httptest.NewServer(other)
	t.Cleanup(otherSrv.Close)

	other.Put("flags/second.yaml", []byte(flagYAML(7)))
	other.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

	release := other.Hang()
	t.Cleanup(release)

	remote.connection += "  other:\n    type: http\n    url: " + otherSrv.URL + "\n"
	remote.sources = "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
		"    - {connection: other, key: flagsets/second.yaml}\n"
	remote.lanes = 2

	rig := startRelay(t, &rigOptions{
		remote: remote, extra: "evaluation: {environment: test}\n",
		lookupEnv: func(name string) (string, bool) {
			if name == httpTokenEnv {
				return httpToken(), true
			}

			return "", false
		},
	})

	// the flag set of the server that answers is served: this is the generation 1 of the relay
	rig.awaitRound(func(res flagruntime.RoundResult) bool { return res.ContentApplied })

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	status, _ = rig.evaluate(cloudSecondKey)
	assert.Equal(
		t,
		http.StatusUnauthorized,
		status,
		"the flag set of the server that has not answered is not served yet",
	)

	// serving and readiness are separate: the relay serves, and says that the first pull is not complete
	status, body := get(t, rig.opsURL+readyPath, nil)
	assert.Equal(t, http.StatusServiceUnavailable, status)
	assert.JSONEq(t, `{"ready":false,"reason":"waiting-for-flag-sets"}`, body)

	sources := flagSourcesOf(t, rig)
	assert.Equal(t, []string{"other/flagsets/second.yaml"}, sources.WaitingFor)
	require.Len(t, sources.IncompleteSources, 1)
	assert.Equal(t, "other/flagsets/second.yaml", sources.IncompleteSources[0].Source)
	assert.False(t, sources.StartTimedOut)

	// a change stream that joins now gets the state of the flag set that is served, and then its changes
	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)

	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.store.gen++

	tick(t, rig)
	awaitApplied(t, rig, rig.store.gen)

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, tenantKey), told.id, "the stream is told the id of the new state")

	// the server answers: its flag set appears, with no restart, and the relay is ready with nothing left to wait for
	release()

	rig.store.gen++
	awaitApplied(t, rig, rig.store.gen)

	status, value = rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 7, value, 0)

	sources = flagSourcesOf(t, rig)
	assert.Empty(t, sources.WaitingFor)
	assert.Empty(t, sources.IncompleteSources)

	status, body = get(t, rig.opsURL+readyPath, nil)
	assert.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"ready":true,"state":"serving"}`, body)
}

// A source that never answers ends the start at the start timeout: the process path returns exit status 1, with the
// cause in the log (the source, no secret), and nothing is served as ready.
func TestE2E_RelayStartTimeoutWithAnUnreadSourceExitsWithStatusOne(t *testing.T) {
	t.Parallel()

	control, other := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	remote, _ := httpRemote(t, control)

	otherSrv := httptest.NewServer(other)
	t.Cleanup(otherSrv.Close)

	other.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

	release := other.Hang()
	t.Cleanup(release)

	remote.connection += "  other:\n    type: http\n    url: " + otherSrv.URL + "\n"
	remote.sources = "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
		"    - {connection: other, key: flagsets/second.yaml}\n"
	remote.lanes = 2

	rig := startRelay(t, &rigOptions{
		remote: remote, extra: "evaluation: {environment: test}\nstartTimeout: 2s\n",
		lookupEnv: func(name string) (string, bool) {
			if name == httpTokenEnv {
				return httpToken(), true
			}

			return "", false
		},
	})

	select {
	case code := <-rig.done:
		assert.Equal(t, 1, code, "the process exits with status 1 when a source was never read")
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not exit at the start timeout")
	}

	logs := rig.stderr.String()
	assert.Contains(t, logs, "the start timeout is over and a flag source was never read")
	assert.Contains(t, logs, "other/flagsets/second.yaml")
	assert.NotContains(t, logs, httpToken())

	// one ERROR line at the bound carries the unread sources; the line of the stop does not repeat them
	var carrying int

	for line := range strings.SplitSeq(logs, "\n") {
		if strings.Contains(line, `"level":"error"`) && strings.Contains(line, "other/flagsets/second.yaml") {
			carrying++
		}
	}

	assert.Equal(t, 1, carrying, "exactly one ERROR line names the unread source")
	assert.Contains(t, logs, "the core stopped: the start failed")
}
