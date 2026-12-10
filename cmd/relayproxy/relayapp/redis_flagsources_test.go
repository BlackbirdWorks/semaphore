package relayapp_test

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	redisUser    = "planted-reader-7702"
	redisPwEnv   = "REDIS_FLAGS_PASSWORD"
	redisExtra   = "evaluation:\n  environment: test\n"
	redisReplyNo = "-NOPERM this user has no permissions to run the 'get' command\r\n"
)

// redisRemote is the flag store of a relay on a Redis server (the stub of the segment store tests, with a login): the
// flag set files and flag files are string keys. With byKey the sources name the flag set files, otherwise the relay
// lists the prefix flagsets/.
type redisRemote struct {
	*remoteStore

	stub *dialtest.Stub
	kept map[string]string
	env  map[string]string
	mu   sync.Mutex
}

func newRedisRemote(t *testing.T, byKey bool, connExtra string) *redisRemote {
	t.Helper()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword())

	remote := &redisRemote{stub: stub, kept: map[string]string{}, env: map[string]string{redisPwEnv: redisPassword()}}
	remote.remoteStore = &remoteStore{
		connection: "    type: redis\n    addresses: [\"" + stub.Address() + "\"]\n    username: " + redisUser +
			"\n    password: {fromEnv: " + redisPwEnv + "}\n" + connExtra,
		put: func(key string, data []byte) {
			remote.mu.Lock()
			remote.kept[key] = string(data)
			remote.mu.Unlock()

			stub.Put(key, string(data))
		},
		remove: func(key string) {
			remote.mu.Lock()
			delete(remote.kept, key)
			remote.mu.Unlock()

			stub.Delete(key)
		},
	}

	if byKey {
		remote.sources = "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n"
		remote.keepsMissing = true
		// two sources, so two loops: the tick scheduler of the rig is a barrier of them
		remote.lanes = 2
	}

	return remote
}

// restore puts back what was put before a key was lost.
func (r *redisRemote) restore() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for key, value := range r.kept {
		r.stub.Put(key, value)
	}
}

func (r *redisRemote) lookup(name string) (string, bool) {
	value, ok := r.env[name]

	return value, ok
}

// The relay on Redis, flag set files found by listing a prefix: flags served through OFREP, a new flag set file, a
// changed flag file, a removed flag set file, and a change stream that was open before a change is told once with the
// id of the new state.
func TestE2E_RelayRedisSource(t *testing.T) {
	t.Parallel()

	remote := newRedisRemote(t, false, "")

	runCloudRelay(t, remote.remoteStore, remote.env)
}

// The same, with the flag set files named by key.
func TestE2E_RelayRedisSourceByKey(t *testing.T) {
	t.Parallel()

	remote := newRedisRemote(t, true, "")

	runCloudRelay(t, remote.remoteStore, remote.env)
}

// Nothing of the login shows in what the relay prints or serves, also while the server refuses.
func TestE2E_RelayRedisSourceNeverShowsTheLogin(t *testing.T) {
	t.Parallel()

	remote := newRedisRemote(t, false, "")

	runCredentialScan(t, remote.remoteStore, remote.env, func() {
		remote.stub.FailCommand("SCAN", redisReplyNo)
		remote.stub.FailCommand("GETRANGE", redisReplyNo)
	}, []string{redisPassword(), redisUser, "PLANTED-REDIS", "planted-reader"})
}

// A flag set file that the server stops serving keeps its flags, the status shows the problem once, and the flag set
// follows when the server is back.
func TestE2E_RelayRedisSourceKeepsFlagsWhileTheServerIsAway(t *testing.T) {
	t.Parallel()

	const refused = "-NOAUTH Authentication required.\r\n"

	tests := []struct {
		away func(r *redisRemote)
		back func(r *redisRemote)
		name string
	}{
		{
			name: "the key is deleted and written again",
			away: func(r *redisRemote) { r.stub.Delete("flagsets/" + tenantSet + ".yaml") },
			back: func(r *redisRemote) { r.restore() },
		},
		{
			name: "NOPERM",
			away: func(r *redisRemote) {
				r.stub.FailCommand("GETRANGE", redisReplyNo)
				r.stub.FailCommand("SCAN", redisReplyNo)
			},
			back: func(r *redisRemote) { r.stub.FailCommand("GETRANGE", ""); r.stub.FailCommand("SCAN", "") },
		},
		{
			name: "NOAUTH",
			away: func(r *redisRemote) { r.stub.FailCommand("GETRANGE", refused); r.stub.FailCommand("SCAN", refused) },
			back: func(r *redisRemote) { r.stub.FailCommand("GETRANGE", ""); r.stub.FailCommand("SCAN", "") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			remote := newRedisRemote(t, true, "")

			runKeptWhileAway(t, remote.remoteStore, remote.env, func() { tt.away(remote) }, func() { tt.back(remote) })
		})
	}
}

// A server that cannot answer now (loading its data, or gone) is a pass that failed: the flags stay as they were, the
// log says so, and a change made meanwhile is served when the server answers again.
func TestE2E_RelayRedisSourceKeepsFlagsWhenAPassFails(t *testing.T) {
	t.Parallel()

	remote := newRedisRemote(t, false, "")
	rig := startRelay(t, &rigOptions{remote: remote.remoteStore, extra: redisExtra, lookupEnv: remote.lookup})
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	loading := "-LOADING Redis is loading the dataset in memory\r\n"
	remote.stub.FailCommand("SCAN", loading)
	remote.stub.FailCommand("GETRANGE", loading)
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))

	rig.tickRound()
	rig.tickRound()

	assert.True(t, rig.stderr.awaitContains("the pass failed"), rig.stderr.String())

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0, "the flags of before")

	remote.stub.FailCommand("SCAN", "")
	remote.stub.FailCommand("GETRANGE", "")

	rig.store.gen++
	rig.pollNext(rig.store.gen)

	_, value = rig.evaluate(tenantKey)
	assert.InDelta(t, 2, value, 0)
}

// Another key of the server changes: no flag set reloads and the stream is told nothing. The next real change is the
// next event.
func TestE2E_RelayRedisSourceIgnoresAnotherKey(t *testing.T) {
	t.Parallel()

	remote := newRedisRemote(t, true, "")
	rig := startRelay(t, &rigOptions{remote: remote.remoteStore, extra: redisExtra, lookupEnv: remote.lookup})
	rig.awaitGeneration(1)

	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	remote.stub.Put("notes", "one")
	remote.stub.Put("flagsets/unlisted.yaml", "a: 1\n")
	rig.tickRound()

	remote.stub.Put("notes", "two")
	rig.tickRound()

	assert.Equal(t, state, stateID(t, rig.url, tenantKey), "the state did not move")

	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	// The relay may still announce the state the observer joined at (the delivery of a generation is queued after the
	// generation is served): that event carries the old id and says nothing new. The first event with another id is
	// the real change.
	told := observer.nextNot(t, state)
	assert.NotEqual(t, state, told.id, "the first event of the stream is the real change")
	assert.Equal(t, stateID(t, rig.url, tenantKey), told.id)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)
}

const (
	goffExtra = redisExtra + "flags:\n  sources:\n    - {connection: " + connName + ", key: goff-flags.json}\n" +
		"  apiKeys: [" + tenantKey + "]\n"
	goffConn = "    flagFiles: [{key: goff-flags.json, prefix: \"goff:\"}]\n"
)

// goffFlag is the JSON of a flag with one variation valued value, as GO Feature Flag keeps it in a Redis key.
func goffFlag(value int) string {
	return `{"variations":{"v":` + strconv.Itoa(value) + `},"defaultRule":{"variation":"v"}}`
}

// A GO Feature Flag layout: one flag for each key under a prefix. The relay serves the flags, one changed key is one
// new state with that flag changed, an unchanged poll is no event, a broken value keeps the flags, and a stream that
// was open before a change is told once with the id of the new state.
func TestE2E_RelayRedisSourceGOFFLayout(t *testing.T) {
	t.Parallel()

	remote := newRedisRemote(t, false, goffConn)
	// the prefix source and the flags section of the bootstrap file: two loops, which the tick scheduler of the rig waits
	// for
	remote.lanes = 2
	remote.stub.Put("goff:f", goffFlag(1))
	remote.stub.Put("goff:g", goffFlag(5))

	rig := startRelay(t, &rigOptions{
		remote: remote.remoteStore, extra: goffExtra, lookupEnv: remote.lookup, direct: func(*store) {},
	})
	rig.awaitGeneration(1)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":5`)

	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	// an unchanged poll is no event: a key written again with the same bytes moves nothing
	remote.stub.Put("goff:f", goffFlag(1))
	rig.tickRound()
	assert.Equal(t, state, stateID(t, rig.url, tenantKey))

	// one flag key changed: one new state, with that flag changed and the other as it was
	remote.stub.Put("goff:f", goffFlag(2))

	rig.store.gen++
	rig.pollNext(rig.store.gen)

	// The relay may still announce the state the observer joined at (the delivery of a generation is queued after the
	// generation is served): that event carries the old id and says nothing new. The first event with another id is
	// the real change.
	told := observer.nextNot(t, state)
	assert.NotEqual(t, state, told.id)
	assert.Equal(t, stateID(t, rig.url, tenantKey), told.id, "the stream tells the id of the new state")

	_, value = rig.evaluate(tenantKey)
	assert.InDelta(t, 2, value, 0)

	_, body = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Contains(t, body, `"value":5`)

	// a value that is not JSON is one unreadable flag, not a failed file: the flag keeps the definition held, a flag
	// with none held is absent, the other flags are served, the status of the file stays healthy and the log says so
	// once, and /info counts them in the incremental state of the file.
	remote.stub.Put("goff:g", "{broken")
	remote.stub.Put("goff:n", "{broken")

	const notJSONLine = "values that are no JSON are not read"

	rig.tickRound()
	require.True(t, rig.stderr.awaitContains(notJSONLine), rig.stderr.String())

	for range 3 {
		rig.tickRound()
	}

	assert.Equal(t, 1, strings.Count(rig.stderr.String(), notJSONLine), "one log line for the unreadable flags")
	assert.Empty(t, rig.infoInvalid(t), "the file is not failed")
	assert.Equal(t, 2, rig.infoUnreadable(t), "/info counts the two unreadable values")

	_, value = rig.evaluate(tenantKey)
	assert.InDelta(t, 2, value, 0, "the readable flag is served")

	_, body = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Contains(t, body, `"value":5`, "the broken flag keeps its last good definition")

	status, _ = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/n", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Equal(t, http.StatusNotFound, status, "a flag that was never held is absent")

	// repaired, and a new flag key: both served after the next poll
	remote.stub.Put("goff:g", goffFlag(6))
	remote.stub.Put("goff:h", goffFlag(7))
	remote.stub.Delete("goff:n")

	rig.store.gen++
	rig.pollNext(rig.store.gen)

	assert.Zero(t, rig.infoUnreadable(t), "repaired and deleted: nothing is unreadable")

	_, body = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/h", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Contains(t, body, `"value":7`)

	_, body = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Contains(t, body, `"value":6`, "the repaired flag is served")

	// a flag key that is deleted is a flag that is gone
	remote.stub.Delete("goff:h")

	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, _ = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/h", ofrepBody,
		http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
	assert.Equal(t, http.StatusNotFound, status)

	// every flag key deleted is the newest state too: the flags are gone, not kept for ever
	remote.stub.Delete("goff:f")
	remote.stub.Delete("goff:g")

	rig.store.gen++
	rig.pollNext(rig.store.gen)

	for _, name := range []string{"f", "g"} {
		status, _ = doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/"+name, ofrepBody,
			http.Header{headerContentType: {mimeJSON}, headerAPIKey(): {tenantKey}})
		assert.Equal(t, http.StatusNotFound, status, name)
	}
}

func redisPassword() string {
	return testsecret.Decode("UExBTlRFRC1SRURJUy1QQVNTV09SRC0zMzE4")
}
