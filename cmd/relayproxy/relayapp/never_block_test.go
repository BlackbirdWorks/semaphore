package relayapp_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// hungBound is shorter than the 20 seconds after which the request of a hung server ends by itself: a generation that
// is applied within it did not wait for that request.
const hungBound = 5 * time.Second

// The relay with two http servers, one of which accepts a request and never answers it, and the default timeouts of
// the connections (the request ends after 20 seconds without an answer: the test never waits for that). The flag set of
// the server that answers is served, and told to an open change stream once, with the id of its new state, while the
// request of the other is in flight; the flag set of the hung server keeps what it served, and follows when the server
// answers.
func TestE2E_RelayHungHTTPServerDoesNotHoldTheOtherFlagSets(t *testing.T) {
	t.Parallel()

	control, other := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	remote, _ := httpRemote(t, control)

	otherSrv := httptest.NewServer(other)
	t.Cleanup(otherSrv.Close)

	other.Put("flags/second.yaml", []byte(flagYAML(7)))
	other.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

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
	rig.awaitGeneration(1)

	status, value := rig.evaluate(cloudSecondKey)
	require.Equal(t, http.StatusOK, status)
	require.InDelta(t, 7, value, 0)

	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)

	// the other server hangs, and both flag sets change
	release := other.Hang()
	t.Cleanup(release)

	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.store.gen++

	other.Put("flags/second.yaml", []byte(flagYAML(8)))

	tick(t, rig)
	awaitApplied(t, rig, rig.store.gen)

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0, "the flag set of the server that answers is served at once")

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, tenantKey), told.id, "the stream is told the id of the new state")

	status, value = rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 7, value, 0, "the flag set of the hung server keeps what it served")

	// the server answers: its flag set follows, and the stream of the other one is not told again
	release()

	select {
	case <-rig.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the loops of the change source did not wait for their next tick")
	}

	// the answer of the released request is the flag set at the time of the request: it is applied on its own, and the
	// next change is made after that, so that the generation that the test waits for is the one of that change
	rig.store.gen++
	awaitApplied(t, rig, rig.store.gen)

	status, value = rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 8, value, 0, "the flag set of the server that was hung follows when it answers")

	rig.store.gen++

	other.Put("flags/second.yaml", []byte(flagYAML(9)))
	tick(t, rig)
	awaitApplied(t, rig, rig.store.gen)

	status, value = rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 9, value, 0)
}

// tick lets the loops that wait go on; the loop of a hung server is not one of them.
func tick(t *testing.T, rig *relayRig) {
	t.Helper()

	select {
	case rig.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(t, "no loop of the change source is waiting for a tick")
	}
}

// awaitApplied waits for the engine to apply the generation, for less than the timeout of a hung request.
func awaitApplied(t *testing.T, rig *relayRig, gen uint64) {
	t.Helper()

	timeout := time.After(hungBound)

	for {
		select {
		case res := <-rig.rounds:
			if res.Outcome == flagruntime.OutcomeApplied && res.Generation == gen-rig.baseGen+rig.extraGen {
				return
			}
		case <-timeout:
			require.FailNow(t, "the generation was not applied while the other server hangs", rig.stderr.String())
		}
	}
}
