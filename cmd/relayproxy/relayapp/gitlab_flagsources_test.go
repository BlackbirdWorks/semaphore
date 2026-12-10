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
	"github.com/blackbirdworks/semaphore/testhelpers/gitlabfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	gitlabTokenEnv = "GL_TOKEN"
	gitlabSlug     = "acme/team/flags"
	gitlabExtra    = "evaluation:\n  environment: test\n"
)

// gitlabRemote is the flag store of a relay on a GitLab repository served by the fake: the flag set files are named by
// key, the token is required, and the endpoint is the one of a self-managed GitLab (below /gitlab).
func gitlabRemote(t *testing.T, fake *gitlabfake.Server, branch string) *remoteStore {
	t.Helper()

	fake.RequireToken(gitlabToken())

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	return &remoteStore{
		connection: "    type: gitlab\n    repositorySlug: " + gitlabSlug + "\n    branch: " + branch +
			"\n    endpoint: " + srv.URL + "/gitlab\n    gitlabToken: {fromEnv: " + gitlabTokenEnv + "}\n",
		sources: "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n",
		put:    fake.Put,
		remove: fake.Delete,

		keepsMissing: true,
		// the two key lines are two sources, and each has its loop
		lanes: 2,
	}
}

func gitlabEnv() map[string]string { return map[string]string{gitlabTokenEnv: gitlabToken()} }

// The relay on a GitLab repository: flags served through OFREP, a new flag set file, a changed flag file, a removed
// flag set file keeps its flags, and a change stream that was open before a change is told once with the id of the
// new state. The fake serves only the branch, so every answer proves that the ref was sent.
func TestE2E_RelayGitLabSource(t *testing.T) {
	t.Parallel()

	for _, branch := range []string{"main", "release/2"} {
		t.Run(branch, func(t *testing.T) {
			t.Parallel()

			runCloudRelay(
				t,
				gitlabRemote(t, gitlabfake.New("/gitlab", gitlabSlug, branch, httpfake.ETag), branch),
				gitlabEnv(),
			)
		})
	}
}

// The token and nothing of it shows in what the relay prints or serves, also while the repository fails.
func TestE2E_RelayGitLabSourceNeverShowsTheToken(t *testing.T) {
	t.Parallel()

	fake := gitlabfake.New("/gitlab", gitlabSlug, "main", httpfake.ETag)
	remote := gitlabRemote(t, fake, "main")

	runCredentialScan(t, remote, gitlabEnv(), func() { fake.Throttle(time.Unix(1_900_000_000, 0), 5) },
		[]string{gitlabToken(), "PLANTED-GITLAB-TOKEN"})
}

// A flag set file that the repository stops serving (a 404, a refused token) keeps its flags; the status shows the
// problem and the flag set follows when the file is back.
func TestE2E_RelayGitLabSourceKeepsFlagsWhileTheFileIsAway(t *testing.T) {
	t.Parallel()

	const file = "flagsets/" + tenantSet + ".yaml"

	tests := []struct {
		away func(fake *gitlabfake.Server)
		back func(fake *gitlabfake.Server)
		name string
	}{
		{
			name: "a 404",
			away: func(fake *gitlabfake.Server) { fake.Delete(file) },
			back: func(fake *gitlabfake.Server) { fake.Put(file, []byte(httpTenantSet)) },
		},
		{
			name: "a 401",
			away: func(fake *gitlabfake.Server) { fake.RequireToken("another") },
			back: func(fake *gitlabfake.Server) { fake.RequireToken(gitlabToken()) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := gitlabfake.New("/gitlab", gitlabSlug, "main", httpfake.ETag)

			runKeptWhileAway(t, gitlabRemote(t, fake, "main"), gitlabEnv(),
				func() { tt.away(fake) }, func() { tt.back(fake) })
		})
	}
}

// A poll of files that did not change asks with the ETag, is answered with 304 for every file, and downloads no body:
// The token and the branch go with every request.
func TestE2E_RelayGitLabSourceUnchangedPollsCostNoBody(t *testing.T) {
	t.Parallel()

	fake := gitlabfake.New("/gitlab", gitlabSlug, "main", httpfake.ETag)
	// both flag set files exist, so that no request of a poll is a 404
	fake.Put("flags/second.yaml", []byte(flagYAML(7)))
	fake.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

	rig := startRelay(t, &rigOptions{
		remote: gitlabRemote(t, fake, "main"), extra: gitlabExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := gitlabEnv()[name]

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
		assert.Equal(t, gitlabToken(), req.Token)
		assert.Equal(t, "main", req.Ref)
		assert.Contains(t, req.URI, "/api/v4/projects/acme%2Fteam%2Fflags/repository/files/")
		assert.Contains(t, req.URI, "%2Eyaml/raw?ref=main")
	}
}

// A reply that says the request limit is used up is a transient failure: the relay keeps serving its flags, logs the
// failed pass, and reads the repository again when the limit is over.
func TestE2E_RelayGitLabSourceRateLimit(t *testing.T) {
	t.Parallel()

	fake := gitlabfake.New("/gitlab", gitlabSlug, "main", httpfake.ETag)
	rig := startRelay(t, &rigOptions{
		remote: gitlabRemote(t, fake, "main"), extra: gitlabExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := gitlabEnv()[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	// the reset time is already past on the clock of the test, so the answer closes nothing (the wait itself is tested
	// with the clock of the relay core and of the store)
	fake.Throttle(clocktest.Instant().Add(-time.Hour), 0)
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.tickRound()

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status, "the flag set is still served")
	assert.InDelta(t, 1, value, 0, "with the flags it had")
	assert.Contains(t, rig.stderr.String(), "the pass failed")
	assert.NotContains(t, rig.stderr.String(), gitlabToken())

	fake.Throttle(time.Time{}, 0)

	rig.store.gen++

	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0, "the change is read when the limit is over")
}

func gitlabToken() string {
	return testsecret.Decode("UExBTlRFRC1HSVRMQUItVE9LRU4tNDcxMQ==")
}
