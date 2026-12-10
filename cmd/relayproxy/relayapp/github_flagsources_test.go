package relayapp_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
)

const (
	githubTokenEnv = "GH_TOKEN"
	githubSlug     = "acme/flags"
	githubExtra    = "evaluation:\n  environment: test\n"
)

// githubRemote is the flag store of a relay on a GitHub repository served by the fake: the flag set files are named by
// key, the token is required, and the endpoint is the one of a GitHub Enterprise Server (the API below /api/v3).
func githubRemote(t *testing.T, fake *githubfake.Server, branch string) *remoteStore {
	t.Helper()

	fake.RequireToken(githubToken())

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	return &remoteStore{
		connection: "    type: github\n    repositorySlug: " + githubSlug + "\n    branch: " + branch +
			"\n    endpoint: " + srv.URL + "/api/v3\n    githubToken: {fromEnv: " + githubTokenEnv + "}\n",
		sources: "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n",
		put:    fake.Put,
		remove: fake.Delete,

		keepsMissing: true,
		// the two key lines are two sources, and each has its loop
		lanes: 2,
	}
}

func githubEnv() map[string]string { return map[string]string{githubTokenEnv: githubToken()} }

// The relay on a GitHub repository: flags served through OFREP, a new flag set file, a changed flag file, a removed
// flag set file keeps its flags, and a change stream that was open before a change is told once with the id of the
// new state. The fake serves only the branch, so every answer proves that the ref was sent.
func TestE2E_RelayGitHubSource(t *testing.T) {
	t.Parallel()

	for _, branch := range []string{"main", "release/2"} {
		t.Run(branch, func(t *testing.T) {
			t.Parallel()

			runCloudRelay(t, githubRemote(t, githubfake.New("/api/v3", githubSlug, branch), branch), githubEnv())
		})
	}
}

// The token and nothing of it shows in what the relay prints or serves, also while the repository fails.
func TestE2E_RelayGitHubSourceNeverShowsTheToken(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", githubSlug, "main")
	remote := githubRemote(t, fake, "main")

	runCredentialScan(t, remote, githubEnv(), func() { fake.Throttle(time.Unix(1_900_000_000, 0)) },
		[]string{githubToken(), "PLANTED-GITHUB-TOKEN"})
}

// A flag set file that the repository stops serving (a 404, a refused token) keeps its flags; the status shows the
// problem and the flag set follows when the file is back.
func TestE2E_RelayGitHubSourceKeepsFlagsWhileTheFileIsAway(t *testing.T) {
	t.Parallel()

	const file = "flagsets/" + tenantSet + ".yaml"

	tests := []struct {
		away       func(fake *githubfake.Server)
		back       func(fake *githubfake.Server)
		name       string
		wantReason string
	}{
		{
			name:       "not found",
			away:       func(fake *githubfake.Server) { fake.Delete(file) },
			back:       func(fake *githubfake.Server) { fake.Put(file, []byte(httpTenantSet)) },
			wantReason: "the object does not exist; the last version is kept",
		},
		{
			name:       "refused",
			away:       func(fake *githubfake.Server) { fake.RequireToken("another") },
			back:       func(fake *githubfake.Server) { fake.RequireToken(githubToken()) },
			wantReason: "the store refuses the object (denied); the last version is kept",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := githubfake.New("/api/v3", githubSlug, "main")

			runKeptWhileAway(t, githubRemote(t, fake, "main"), githubEnv(),
				func() { tt.away(fake) }, func() { tt.back(fake) }, tt.wantReason)
		})
	}
}

// A poll of files that did not change asks with the ETag, is answered with 304 for every file, and downloads no body:
// GitHub does not count a 304 against the request limit. The token and the media type go with every request.
func TestE2E_RelayGitHubSourceUnchangedPollsCostNoBody(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", githubSlug, "main")
	// both flag set files exist, so that no request of a poll is a 404
	fake.Put("flags/second.yaml", []byte(flagYAML(7)))
	fake.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

	rig := startRelay(t, &rigOptions{
		remote: githubRemote(t, fake, "main"), extra: githubExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := githubEnv()[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	before := fake.Counts()
	require.Positive(t, before.Bodies)

	// the signal of the first round is taken, then two rounds of polls that find nothing changed
	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")
	rig.tickRound()
	rig.tickRound()

	after := fake.Counts()
	assert.Equal(t, before.Bodies, after.Bodies, "no body was downloaded")
	assert.Positive(t, after.NotModified-before.NotModified)
	assert.Equal(t, after.Requests-before.Requests, after.NotModified-before.NotModified, "every request was a 304")

	for _, req := range fake.Requests() {
		assert.Equal(t, "Bearer "+githubToken(), req.Authorization)
		assert.Equal(t, "application/vnd.github.raw", req.Accept)
		assert.Equal(t, "main", req.Ref)
		assert.Equal(t, "ref=main", req.RawQuery)
	}
}

// A reply that says the request limit is used up is a transient failure: the relay keeps serving its flags, logs the
// failed pass, and reads the repository again when the limit is over.
func TestE2E_RelayGitHubSourceRateLimit(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", githubSlug, "main")
	rig := startRelay(t, &rigOptions{
		remote: githubRemote(t, fake, "main"), extra: githubExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := githubEnv()[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	// the reset time is already past on the clock of the test, so the answer closes nothing (the wait itself is tested
	// with the clock of the relay core and of the store)
	fake.Throttle(clocktest.Instant().Add(-time.Hour))
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.tickRound()

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status, "the flag set is still served")
	assert.InDelta(t, 1, value, 0, "with the flags it had")
	assert.Contains(t, rig.stderr.String(), "the pass failed")
	assert.NotContains(t, rig.stderr.String(), githubToken())

	fake.Throttle(time.Time{})

	rig.store.gen++

	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0, "the change is read when the limit is over")
}

func githubToken() string {
	return testsecret.Decode("UExBTlRFRC1HSVRIVUItVE9LRU4tNDcxMQ==")
}
