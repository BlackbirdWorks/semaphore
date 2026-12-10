package relayapp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// keptLine is in the warning of the flag data about a flag set file that keeps its last version; the warning of
	// the polling layer, written at each round while the outage lasts, does not carry it.
	keptLine     = `"keptPrevious":true`
	httpTokenEnv = "WEB_TOKEN"
)

// httpRemote is the flag store of a relay on an http server: the flag set files are named by key, and the token is a
// header the server requires.
func httpRemote(t *testing.T, fake *httpfake.Server) (*remoteStore, *httptest.Server) {
	t.Helper()

	fake.RequireHeader("Authorization", httpToken())

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	return &remoteStore{
		connection: "    type: http\n    url: " + srv.URL + "\n    headers:\n      Authorization: {fromEnv: " +
			httpTokenEnv + "}\n",
		sources: "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n",
		put:    fake.Put,
		remove: fake.Delete,

		keepsMissing: true,
		lanes:        2,
	}, srv
}

// The relay on an http server, with each kind of validator: flags served through OFREP, a changed flag file, a flag
// set file that was a 404 and appears, a removed flag set file; a change stream that was open before a change is told
// once, with the id of the new state.
func TestE2E_RelayHTTPSource(t *testing.T) {
	t.Parallel()

	for name, validators := range map[string]httpfake.Validators{
		"etag": httpfake.ETag, "last modified": httpfake.LastModified, "no validator": httpfake.None,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			remote, _ := httpRemote(t, httpfake.New(validators))

			runCloudRelay(t, remote, map[string]string{httpTokenEnv: httpToken()})
		})
	}
}

// The header values of an http connection never show in what the relay prints or serves, also while its server fails.
func TestE2E_RelayHTTPSourceNeverShowsACredential(t *testing.T) {
	t.Parallel()

	remote, srv := httpRemote(t, httpfake.New(httpfake.ETag))

	runCredentialScan(t, remote, map[string]string{httpTokenEnv: httpToken()}, srv.Close,
		[]string{httpToken(), "PLANTED-HTTP-TOKEN"})
}

// httpTenantSet is the flag set file of the tenant as the store of the test wrote it.
const httpTenantSet = "name: " + tenantSet + "\napiKeys: [" + tenantKey + "]\n" +
	"flags:\n  - {key: flags/" + flagsObject + ".yaml}\n"

// A flag set file that a source names by its key and that the server stops serving for a while (a deploy, a proxy
// that blinks: a 404, or a refusal) keeps its flags, as GO Feature Flag keeps its last flags when a retrieval fails.
// OFREP serves the last flags, the status shows the problem and that the last version is kept, an open change stream
// is told nothing by the problem, and the flag set follows when the file is back.
func TestE2E_RelayHTTPSourceKeepsFlagsWhileTheFileIsAway(t *testing.T) {
	t.Parallel()

	tests := []struct {
		away func(fake *httpfake.Server)
		back func(fake *httpfake.Server)
		name string
	}{
		{
			name: "not found",
			away: func(fake *httpfake.Server) { fake.Delete("flagsets/" + tenantSet + ".yaml") },
			back: func(fake *httpfake.Server) { fake.Put("flagsets/"+tenantSet+".yaml", []byte(httpTenantSet)) },
		},
		{
			name: "refused",
			away: func(fake *httpfake.Server) {
				fake.RequireHeader("Authorization", "Bearer "+testsecret.Decode("YW5vdGhlci10b2tlbg=="))
			},
			back: func(fake *httpfake.Server) { fake.RequireHeader("Authorization", httpToken()) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := httpfake.New(httpfake.ETag)
			remote, _ := httpRemote(t, fake)

			runKeptWhileAway(t, remote, map[string]string{httpTokenEnv: httpToken()},
				func() { tt.away(fake) }, func() { tt.back(fake) })
		})
	}
}

// runKeptWhileAway is the check of a flag set file that a source names by its key and that the store stops serving
// for a while: away makes the store refuse or lose the file, back repairs it.
//
// The problem names the cause with the words "the last version is kept" unless wantReason gives the words of another
// failure (a store that is not there is a failure of the source, not a missing object).
func runKeptWhileAway(
	t *testing.T,
	remote *remoteStore,
	env map[string]string,
	away, back func(),
	wantReason ...string,
) {
	t.Helper()

	rig := startRelay(t, &rigOptions{
		remote: remote, extra: "evaluation:\n  environment: test\n",
		lookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)

	// a change, so that the reader has polled once and the stream has told the new state
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.poll()

	told := observer.nextNot(t, state)
	require.Equal(t, stateID(t, rig.url, tenantKey), told.id)

	away()

	file := connName + "/flagsets/" + tenantSet + ".yaml"

	// the consumer reads the events after the round: tick until the status has the problem
	problem := rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
		_, found := invalid[file]

		return found
	})[file]
	assert.True(t, problem.KeptPrevious)
	assert.Contains(t, problem.Reason, append(wantReason, "the last version is kept")[0])

	// the consumer publishes the status first and writes its log line after it (flagdata apply, then noteInvalid),
	// and the rig has no signal for the end of that pass: wait for the line itself, woken by each write
	require.True(t, rig.stderr.awaitContains(keptLine), "the log line of the kept flag set")

	// the line is written once for the outage, not once per round
	for range 3 {
		rig.tickRound()
	}

	assert.Equal(t, 1, strings.Count(rig.stderr.String(), keptLine), "one log line for the outage")

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status, "the flag set is still served")
	assert.InDelta(t, 2, value, 0, "with the flags it served")

	back()

	rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
		_, found := invalid[file]

		return !found
	})

	// the problem and the recovery told the stream nothing: the next event is the next change
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(3)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 3, value, 0)

	after := observer.next(t)
	assert.NotEqual(t, told.id, after.id)
	assert.Equal(t, stateID(t, rig.url, tenantKey), after.id)
}

// infoInvalid is what /info says of the flag set files that cannot be served as they are, by file.
func (r *relayRig) infoInvalid(t *testing.T) map[string]model.FlagSourceInvalidInfo {
	t.Helper()

	status, body := get(t, r.opsURL+infoPath, http.Header{headerAccept: {mimeJSON}})
	require.Equal(t, http.StatusOK, status, body)

	var info struct {
		Config struct {
			FlagSources *model.FlagSourceInfo `json:"flagSources"`
		} `json:"config"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config.FlagSources, body)

	out := map[string]model.FlagSourceInvalidInfo{}
	for _, inv := range info.Config.FlagSources.Invalid {
		out[inv.File] = inv
	}

	return out
}

// tickUntilInfo lets the reader poll until the flag set files that /info calls invalid satisfy ok, at most a few
// rounds: the consumer reads the events of a round after the round ends. It returns them.
func (r *relayRig) tickUntilInfo(
	t *testing.T, ok func(map[string]model.FlagSourceInvalidInfo) bool,
) map[string]model.FlagSourceInvalidInfo {
	t.Helper()

	for range 20 {
		r.tickRound()

		if invalid := r.infoInvalid(t); ok(invalid) {
			return invalid
		}
	}

	require.FailNow(t, "the status did not change", r.stderr.String())

	return nil
}

// infoUnreadable is the number of unreadable items that /info shows in the incremental state of the files of the
// connection of the rig.
func (r *relayRig) infoUnreadable(t *testing.T) int {
	t.Helper()

	status, body := get(t, r.opsURL+infoPath, http.Header{headerAccept: {mimeJSON}})
	require.Equal(t, http.StatusOK, status, body)

	var info struct {
		Config struct {
			Incremental []model.IncrementalInfo `json:"incremental"`
		} `json:"config"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &info, jsonkit.Lenient()))

	for _, conn := range info.Config.Incremental {
		if conn.Connection != connName {
			continue
		}

		total := 0
		for i := range conn.Files {
			total += conn.Files[i].UnreadableItems
		}

		return total
	}

	require.FailNow(t, "/info has no incremental state for the connection", body)

	return 0
}

func httpToken() string {
	return "Bearer " + testsecret.Decode("UExBTlRFRC1IVFRQLVRPS0VOLTQ3MTE=")
}
