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
	"github.com/blackbirdworks/semaphore/testhelpers/bitbucketfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	bitbucketTokenEnv = "BB_TOKEN"
	bitbucketSlug     = "acme/flags"
	bitbucketMain     = "main"
	bitbucketExtra    = "evaluation:\n  environment: test\n"
)

// bitbucketRemote is the flag store of a relay on a Bitbucket repository served by the fake: the flag set files are
// named by key, the token is required, and the endpoint has a path prefix (/bb).
func bitbucketRemote(t *testing.T, fake *bitbucketfake.Server, branch string) *remoteStore {
	t.Helper()

	fake.RequireToken(bitbucketToken())

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	return &remoteStore{
		connection: "    type: bitbucket\n    repositorySlug: " + bitbucketSlug + "\n    branch: " + branch +
			"\n    endpoint: " + srv.URL + "/bb\n    bitbucketToken: {fromEnv: " + bitbucketTokenEnv + "}\n",
		sources: "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n",
		put:    fake.Put,
		remove: fake.Delete,

		keepsMissing: true,
		// the two key lines are two sources, and each has its loop
		lanes: 2,
	}
}

func bitbucketEnv() map[string]string { return map[string]string{bitbucketTokenEnv: bitbucketToken()} }

// The relay on a Bitbucket repository: flags served through OFREP, a new flag set file, a changed flag file, a removed
// flag set file keeps its flags, and a change stream that was open before a change is told once with the id of the
// new state. The fake serves only the branch, so every answer proves that the ref was sent.
func TestE2E_RelayBitbucketSource(t *testing.T) {
	t.Parallel()

	for _, branch := range []string{bitbucketMain, "release/3"} {
		t.Run(branch, func(t *testing.T) {
			t.Parallel()

			runCloudRelay(
				t,
				bitbucketRemote(t, bitbucketfake.New("/bb", bitbucketSlug, branch, httpfake.ETag), branch),
				bitbucketEnv(),
			)
		})
	}
}

// The token and nothing of it shows in what the relay prints or serves, also while the repository fails.
func TestE2E_RelayBitbucketSourceNeverShowsTheToken(t *testing.T) {
	t.Parallel()

	fake := bitbucketfake.New("/bb", bitbucketSlug, bitbucketMain, httpfake.ETag)
	remote := bitbucketRemote(t, fake, bitbucketMain)

	runCredentialScan(t, remote, bitbucketEnv(), func() { fake.Throttle(time.Unix(1_900_000_000, 0), 5) },
		[]string{bitbucketToken(), "PLANTED-BITBUCKET-TOKEN"})
}

// A flag set file that the repository stops serving (a 404, a refused token) keeps its flags; the status shows the
// problem and the flag set follows when the file is back.
func TestE2E_RelayBitbucketSourceKeepsFlagsWhileTheFileIsAway(t *testing.T) {
	t.Parallel()

	const file = "flagsets/" + tenantSet + ".yaml"

	tests := []struct {
		away func(fake *bitbucketfake.Server)
		back func(fake *bitbucketfake.Server)
		name string
	}{
		{
			name: "a 404",
			away: func(fake *bitbucketfake.Server) { fake.Delete(file) },
			back: func(fake *bitbucketfake.Server) { fake.Put(file, []byte(httpTenantSet)) },
		},
		{
			name: "a 401",
			away: func(fake *bitbucketfake.Server) { fake.RequireToken("another") },
			back: func(fake *bitbucketfake.Server) { fake.RequireToken(bitbucketToken()) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := bitbucketfake.New("/bb", bitbucketSlug, bitbucketMain, httpfake.ETag)

			runKeptWhileAway(t, bitbucketRemote(t, fake, bitbucketMain), bitbucketEnv(),
				func() { tt.away(fake) }, func() { tt.back(fake) })
		})
	}
}

// A poll of files that did not change asks with the ETag, is answered with 304 for every file, and downloads no body:
// The token and the branch go with every request.
func TestE2E_RelayBitbucketSourceUnchangedPollsCostNoBody(t *testing.T) {
	t.Parallel()

	fake := bitbucketfake.New("/bb", bitbucketSlug, bitbucketMain, httpfake.ETag)
	// both flag set files exist, so that no request of a poll is a 404
	fake.Put("flags/second.yaml", []byte(flagYAML(7)))
	fake.Put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))

	rig := startRelay(t, &rigOptions{
		remote: bitbucketRemote(t, fake, bitbucketMain), extra: bitbucketExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := bitbucketEnv()[name]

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
		assert.Equal(t, "Bearer "+bitbucketToken(), req.Authorization)
		assert.Equal(t, bitbucketMain, req.Ref)
		assert.Contains(t, req.URI, "/bb/2.0/repositories/acme/flags/src/main/")
		assert.Contains(t, req.URI, ".yaml")
	}
}

// A reply that says the request limit is used up is a transient failure: the relay keeps serving its flags, logs the
// failed pass, and reads the repository again when the limit is over.
func TestE2E_RelayBitbucketSourceRateLimit(t *testing.T) {
	t.Parallel()

	fake := bitbucketfake.New("/bb", bitbucketSlug, bitbucketMain, httpfake.ETag)
	rig := startRelay(t, &rigOptions{
		remote: bitbucketRemote(t, fake, bitbucketMain), extra: bitbucketExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := bitbucketEnv()[name]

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
	assert.NotContains(t, rig.stderr.String(), bitbucketToken())

	fake.Throttle(time.Time{}, 0)

	rig.store.gen++

	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0, "the change is read when the limit is over")
}

// A flag file in JSON is read when Bitbucket serves it as application/json (the fake serves a .json file so): it
// is not mistaken for the listing of a directory, and OFREP serves its flag.
func TestE2E_RelayBitbucketSourceReadsAJSONFlagFile(t *testing.T) {
	t.Parallel()

	fake := bitbucketfake.New("/bb", bitbucketSlug, bitbucketMain, httpfake.ETag)
	rig := startRelay(t, &rigOptions{
		remote: bitbucketRemote(t, fake, bitbucketMain), extra: bitbucketExtra,
		lookupEnv: func(name string) (string, bool) {
			value, ok := bitbucketEnv()[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	rig.store.put("flags/second.json", []byte(`{"f":{"variations":{"v":9},"defaultRule":{"variation":"v"}}}`))
	rig.store.put(
		"flagsets/second.yaml",
		[]byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.json}\n"),
	)
	rig.store.gen++
	rig.poll()

	status, value := rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 9, value, 0)
}

func bitbucketToken() string {
	return testsecret.Decode("UExBTlRFRC1CSVRCVUNLRVQtVE9LRU4tNDcxMQ==")
}
