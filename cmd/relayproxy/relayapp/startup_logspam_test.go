package relayapp_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	notUsableText = "a flag set file is not usable"
	readyText     = "a flag set is ready"
	spamSets      = 5
)

// Five flag set files are read while their flag files are not there yet, and another source has not answered: the
// first pull is open, so nothing is told about the flag sets that are not usable yet (a problem is judged against a
// complete read only). When the flag files arrive every flag set serves, one "ready" record tells each, and no record
// names a flag set file that is not usable.
func TestE2E_RelayStartDoesNotWarnAboutFlagSetsWhoseFlagFilesComeLater(t *testing.T) {
	t.Parallel()

	control, other := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	remote, _ := httpRemote(t, control)

	otherSrv := httptest.NewServer(other)
	t.Cleanup(otherSrv.Close)

	other.Put("flags/second.yaml", []byte(flagYAML(7)))
	other.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

	release := other.Hang()
	t.Cleanup(release)

	keys := make([]string, spamSets)

	var sources strings.Builder

	for i := range spamSets {
		keys[i] = fmt.Sprintf("%08d-0000-4000-8000-000000000000", i+1)

		control.Put(fmt.Sprintf("flagsets/s%d.yaml", i), fmt.Appendf(nil,
			"name: s%d\napiKeys: [%s]\nflags:\n  - {key: flags/s%d.yaml}\n", i, keys[i], i))
		fmt.Fprintf(&sources, "    - {connection: %s, key: flagsets/s%d.yaml}\n", connName, i)
	}

	remote.connection += "  other:\n    type: http\n    url: " + otherSrv.URL + "\n"
	remote.sources = sources.String() + "    - {connection: other, key: flagsets/second.yaml}\n"
	// the loops of the control server are the ones the scheduler counts: the loop of the hung server never waits
	remote.lanes = spamSets

	rig := startRelay(t, &rigOptions{
		remote: remote,
		lookupEnv: func(name string) (string, bool) {
			if name == httpTokenEnv {
				return httpToken(), true
			}

			return "", false
		},
	})

	// every loop of the control server ended its first pass: the flag files are not there
	awaitEntered(t, rig)

	assert.Zero(t, strings.Count(rig.stderr.String(), notUsableText), "nothing is told against a partial read")

	for i := range spamSets {
		control.Put(fmt.Sprintf("flags/s%d.yaml", i), []byte(flagYAML(i+1)))
	}

	// a flag file that was missing is read again after two rounds of the loop
	for range 2 {
		tick(t, rig)
		awaitEntered(t, rig)
	}

	rig.awaitRound(func(flagruntime.RoundResult) bool {
		for _, key := range keys {
			status, _ := rig.evaluate(key)
			if status != http.StatusOK {
				return false
			}
		}

		return true
	})

	status, _ := get(t, rig.opsURL+readyPath, nil)
	assert.Equal(t, http.StatusServiceUnavailable, status, "the first pull is still open")
	assert.Zero(t, strings.Count(rig.stderr.String(), notUsableText), "no warning while the flag files arrive")
	assert.Equal(t, spamSets, strings.Count(rig.stderr.String(), readyText), "one record for each flag set")

	// the other server answers: the first pull is complete, and still nothing is wrong
	release()

	// the record of the last flag set is the signal: once it is in the log, a request for the flag set is served
	require.Eventually(t, func() bool { return strings.Count(rig.stderr.String(), readyText) > spamSets }, waitBound,
		time.Millisecond, "the ready record of the second source did not come")

	got, _ := rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, got, "the flag set serves as soon as its ready record is there")

	status, _ = get(t, rig.opsURL+readyPath, nil)
	assert.Equal(t, http.StatusOK, status)
	assert.Zero(t, strings.Count(rig.stderr.String(), notUsableText))
	assert.Equal(t, spamSets+1, strings.Count(rig.stderr.String(), readyText))
}

// awaitEntered waits until every loop of the scheduler ended its round.
func awaitEntered(t *testing.T, rig *relayRig) {
	t.Helper()

	select {
	case <-rig.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the loops of the change source did not end their round", rig.stderr.String())
	}
}
