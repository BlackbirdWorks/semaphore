package relayapp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	kubeNamespace = "flags"
	kubeConfigMap = "flag-sets"
	kubeFilePerm  = 0o600
	kubeExtra     = "evaluation:\n  environment: test\n"
)

// configMapRemote is the flag store of a relay on a ConfigMap served by the fake API server: the flag set files are
// named by key (the shared rig names its objects flagsets/<name>.yaml, so its data keys have a slash: the fake does not
// check the rule of Kubernetes for data keys), the token comes from a file, and the fake keeps a copy of what was put
// so that a deleted ConfigMap can be made again.
type configMapRemote struct {
	*remoteStore

	api  *kubefake.Server
	srv  *httptest.Server
	kept map[string]string
	mu   sync.Mutex
}

// newConfigMapRemote makes the fake API server and the remote on it. The watch is off unless watch is set: the rows
// that count the passes of the reader (a tick for each) must not have the watch start passes of its own.
func newConfigMapRemote(t *testing.T, watch bool) *configMapRemote {
	t.Helper()

	api := kubefake.New()
	api.RequireToken(kubeToken())
	api.Create(kubeNamespace, kubeConfigMap, nil)

	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(kubeToken()+"\n"), kubeFilePerm))

	watchLine := "    watch: false\n"
	if watch {
		watchLine = ""
	}

	remote := &configMapRemote{api: api, srv: srv, kept: map[string]string{}}
	remote.remoteStore = &remoteStore{
		connection: "    type: kubernetesConfigMap\n    namespace: " + kubeNamespace + "\n    configMap: " + kubeConfigMap +
			"\n    endpoint: " + srv.URL + "\n    tokenFile: " + tokenFile + "\n" + watchLine,
		sources: "    - {connection: " + connName + ", key: flagsets/" + tenantSet + ".yaml}\n" +
			"    - {connection: " + connName + ", key: flagsets/second.yaml}\n",
		keepsMissing: true,
		lanes:        2,
		put: func(key string, data []byte) {
			remote.mu.Lock()
			remote.kept[key] = string(data)
			remote.mu.Unlock()

			api.SetKey(kubeNamespace, kubeConfigMap, key, data)
		},
		remove: func(key string) {
			remote.mu.Lock()
			delete(remote.kept, key)
			remote.mu.Unlock()

			api.RemoveKey(kubeNamespace, kubeConfigMap, key)
		},
	}

	return remote
}

// recreate makes the ConfigMap again with what was put before it was deleted.
func (r *configMapRemote) recreate() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.api.Create(kubeNamespace, kubeConfigMap, r.kept)
}

// The relay on a ConfigMap: flags served through OFREP, a new flag set file, a changed flag file, a removed flag set
// file, and a change stream that was open before a change is told once with the id of the new state.
func TestE2E_RelayConfigMapSource(t *testing.T) {
	t.Parallel()

	runCloudRelay(t, newConfigMapRemote(t, false).remoteStore, nil)
}

// The token and nothing of it shows in what the relay prints or serves, also while the API server fails.
func TestE2E_RelayConfigMapSourceNeverShowsTheToken(t *testing.T) {
	t.Parallel()

	remote := newConfigMapRemote(t, false)

	runCredentialScan(t, remote.remoteStore, nil, func() { remote.api.Fail(http.StatusInternalServerError) },
		[]string{kubeToken(), "PLANTED-KUBE-TOKEN"})
}

// A ConfigMap that the API server stops serving (deleted, a refused token) keeps the flags, the status shows the
// problem once, and the flag sets follow when it is back.
func TestE2E_RelayConfigMapSourceKeepsFlagsWhileTheConfigMapIsAway(t *testing.T) {
	t.Parallel()

	tests := []struct {
		away func(r *configMapRemote)
		back func(r *configMapRemote)
		name string
		// wantReason are the words of the problem when they are not "the last version is kept"
		wantReason []string
	}{
		{
			name: "deleted and made again",
			away: func(r *configMapRemote) { r.api.DeleteConfigMap(kubeNamespace, kubeConfigMap) },
			back: func(r *configMapRemote) { r.recreate() },
			// the ConfigMap is the container of every key: it missing is a failure of the source
			wantReason: []string{"could not be read now"},
		},
		{
			name: "a 403", away: func(r *configMapRemote) { r.api.Fail(http.StatusForbidden) },
			back: func(r *configMapRemote) { r.api.Fail(0) },
		},
		{
			name: "the token is refused", away: func(r *configMapRemote) { r.api.RequireToken("another") },
			back: func(r *configMapRemote) { r.api.RequireToken(kubeToken()) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			remote := newConfigMapRemote(t, false)

			runKeptWhileAway(
				t,
				remote.remoteStore,
				nil,
				func() { tt.away(remote) },
				func() { tt.back(remote) },
				tt.wantReason...)
		})
	}
}

// Another key of the same ConfigMap changes: no flag set reloads and the stream is told nothing. The next real change
// is the next event.
func TestE2E_RelayConfigMapSourceIgnoresAnotherKey(t *testing.T) {
	t.Parallel()

	remote := newConfigMapRemote(t, false)
	rig := startRelay(t, &rigOptions{remote: remote.remoteStore, extra: kubeExtra})
	rig.awaitGeneration(1)

	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	// keys that no flag set names: the ConfigMap changes, no flag set does
	remote.api.SetKey(kubeNamespace, kubeConfigMap, "notes.txt", []byte("one"))
	remote.api.SetKey(kubeNamespace, kubeConfigMap, "flagsets/unlisted.yaml", []byte("a: 1\n"))
	rig.tickRound()

	remote.api.SetKey(kubeNamespace, kubeConfigMap, "notes.txt", []byte("two"))
	rig.tickRound()

	assert.Equal(t, state, stateID(t, rig.url, tenantKey), "the state did not move")

	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	// The relay may still announce the state the observer joined at (the delivery of a generation is queued after the
	// generation is served): that event carries the old id and says nothing new. The first event with another id is
	// the real change.
	told := observer.nextNot(t, state)
	assert.NotEqual(t, state, told.id, "the first new state of the stream is the real change")
	assert.Equal(t, stateID(t, rig.url, tenantKey), told.id)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)
}

// With the watch on (the default) a change of the ConfigMap is served without a tick of the reader, and /info shows
// the watch.
func TestE2E_RelayConfigMapSourceWatch(t *testing.T) {
	t.Parallel()

	remote := newConfigMapRemote(t, true)
	rig := startRelay(t, &rigOptions{remote: remote.remoteStore, extra: kubeExtra})
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	<-remote.api.WatchOpened()

	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.awaitGeneration(2) // no tick of the reader: the watch asked for the pass

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	code, body := get(t, rig.opsURL+"/info", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)
	require.Len(t, info.Config.KubernetesWatches, 1)
	assert.Equal(t, connName, info.Config.KubernetesWatches[0].Connection)
	assert.Equal(t, "watching", info.Config.KubernetesWatches[0].State)
	assert.NotContains(t, body, kubeToken())
}

func kubeToken() string {
	return testsecret.Decode("UExBTlRFRC1LVUJFLVRPS0VOLTg4NDI=")
}
