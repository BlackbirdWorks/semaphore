package kubefake_test

import (
	"bufio"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
)

// typeModified is the type of the event of a change.
const typeModified = "MODIFIED"

const watchPath = "/api/v1/namespaces/flags/configmaps?watch=true&fieldSelector=metadata.name%3Dsets"

// event is one line of a watch stream.
type event struct {
	Type   string `json:"type"`
	Object struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Code int `json:"code"`
	} `json:"object"`
}

// stream is an open watch of the test.
type stream struct {
	lines *bufio.Reader
	resp  *http.Response
}

// openWatch opens a watch on the server, and waits until the server has registered it.
func openWatch(t *testing.T, api *kubefake.Server, srv *httptest.Server, query string) *stream {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+query, http.NoBody)
	require.NoError(t, err)

	resp, err := srv.Client().Do(req)
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, resp.Body.Close()) })

	if resp.StatusCode == http.StatusOK {
		<-api.WatchOpened()
	}

	return &stream{lines: bufio.NewReader(resp.Body), resp: resp}
}

// next reads the next event; ok is false at the end of the stream.
func (s *stream) next(t *testing.T) (event, bool) {
	t.Helper()

	line, err := s.lines.ReadString('\n')
	if errors.Is(err, io.EOF) && line == "" {
		return event{}, false // the server ended the stream between two frames
	}

	require.NoError(t, err, "a stream that breaks inside a frame is no clean end")

	var got event

	require.NoError(t, jsonv2.Unmarshal([]byte(strings.TrimSpace(line)), &got, jsonkit.Lenient()))

	return got, true
}

func TestKubeServer_Watch(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	api.Create(nsName, cmName, map[string]string{keyText: "a\n"})

	// the current state first, then each write, then the deletion with a version of its own
	watch := openWatch(t, api, srv, watchPath)
	assert.Equal(t, 1, api.Watches())

	got, ok := watch.next(t)
	require.True(t, ok)
	assert.Equal(t, "ADDED", got.Type)
	assert.Equal(t, api.ResourceVersion(nsName, cmName), got.Object.Metadata.ResourceVersion)

	api.SetKey(nsName, cmName, keyText, []byte("b\n"))
	api.RemoveKey(nsName, cmName, keyText)

	for _, want := range []string{typeModified, typeModified} {
		got, ok = watch.next(t)
		require.True(t, ok)
		assert.Equal(t, want, got.Type)
	}

	api.DeleteConfigMap(nsName, cmName)

	got, ok = watch.next(t)
	require.True(t, ok)
	assert.Equal(t, "DELETED", got.Type)

	// made again (a replaced ConfigMap is a change, a new one an addition)
	api.Create(nsName, cmName, nil)
	api.Create(nsName, cmName, nil)

	for _, want := range []string{"ADDED", typeModified} {
		got, ok = watch.next(t)
		require.True(t, ok)
		assert.Equal(t, want, got.Type)
	}

	// the events of the test, and the end of a stream
	api.SkipVersions(100)
	api.Emit(nsName, cmName, "BOOKMARK", "500", nil)

	got, _ = watch.next(t)
	assert.Equal(t, "BOOKMARK", got.Type)
	assert.Equal(t, "500", got.Object.Metadata.ResourceVersion)

	api.EmitError(nsName, cmName, http.StatusInternalServerError)

	got, _ = watch.next(t)
	assert.Equal(t, "ERROR", got.Type)
	assert.Equal(t, http.StatusInternalServerError, got.Object.Code)

	_, ok = watch.next(t)
	assert.False(t, ok, "an error event ends the stream")
}

func TestKubeServer_WatchResume(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	api.Create(nsName, cmName, nil)

	current := api.ResourceVersion(nsName, cmName)
	api.SetKey(nsName, cmName, keyText, []byte("b\n"))

	// a version older than the ConfigMap is told as one change, a current one is told nothing
	older := openWatch(t, api, srv, watchPath+"&resourceVersion="+current)
	got, ok := older.next(t)
	require.True(t, ok)
	assert.Equal(t, typeModified, got.Type)

	api.CloseWatches()

	_, ok = older.next(t)
	assert.False(t, ok, "the server ends the stream")

	// a version that the server does not keep: one error event with 410, then the end; only the next request is expired
	api.ExpireNext()

	expired := openWatch(t, api, srv, watchPath+"&resourceVersion="+current)
	got, ok = expired.next(t)
	require.True(t, ok)
	assert.Equal(t, "ERROR", got.Type)
	assert.Equal(t, http.StatusGone, got.Object.Code)

	_, ok = expired.next(t)
	assert.False(t, ok)

	fresh := openWatch(t, api, srv, watchPath)
	got, _ = fresh.next(t)
	assert.Equal(t, "ADDED", got.Type, "no version, no expiry")
}

func TestKubeServer_WatchFails(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	api.Create(nsName, cmName, map[string]string{keyText: "a\n"})
	api.FailWatch(http.StatusForbidden)

	denied := openWatch(t, api, srv, watchPath)
	assert.Equal(t, http.StatusForbidden, denied.resp.StatusCode)
	assert.Equal(t, http.StatusOK, ask(t, srv, http.MethodGet, "").status, "the other requests are served")

	api.FailWatch(0)

	// another ConfigMap that is not there: the stream is open and tells nothing, and a request that is no watch is no
	// stream
	empty := openWatch(t, api, srv, "/api/v1/namespaces/flags/configmaps?watch=true&fieldSelector=metadata.name%3Dnone")
	assert.Equal(t, http.StatusOK, empty.resp.StatusCode)

	other := openWatch(t, api, srv, "/api/v1/namespaces/flags/configmaps?watch=true")
	assert.Equal(t, http.StatusNotFound, other.resp.StatusCode)

	elsewhere := openWatch(t, api, srv, "/api/v1/configmaps?watch=true&fieldSelector=metadata.name%3Dsets")
	assert.Equal(t, http.StatusNotFound, elsewhere.resp.StatusCode, "only the ConfigMaps of a namespace are watched")
}

func TestKubeServer_VersionsAndFailures(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	api.SetVersion(nsName, cmName, 5) // no ConfigMap: nothing happens
	api.Create(nsName, cmName, nil)

	first := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.NotEmpty(t, first.Metadata.UID)

	// the same object at a lower version: same uid
	api.SetVersion(nsName, cmName, 1)

	same := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.Equal(t, "1", same.Metadata.ResourceVersion)
	assert.Equal(t, first.Metadata.UID, same.Metadata.UID)

	// made again: another object
	api.Create(nsName, cmName, nil)
	assert.NotEqual(t, first.Metadata.UID, decode(t, ask(t, srv, http.MethodGet, "")).Metadata.UID)

	// a stream that starts with an error frame, and a resume that is refused
	api.ErrorFrames(http.StatusGatewayTimeout)

	framed := openWatch(t, api, srv, watchPath)
	got, ok := framed.next(t)
	require.True(t, ok)
	assert.Equal(t, "ERROR", got.Type)
	assert.Equal(t, http.StatusGatewayTimeout, got.Object.Code)

	api.ErrorFrames(0)
	api.FailResume(http.StatusGatewayTimeout)

	refused := openWatch(t, api, srv, watchPath+"&resourceVersion=999")
	assert.Equal(t, http.StatusGatewayTimeout, refused.resp.StatusCode)

	served := openWatch(t, api, srv, watchPath)
	assert.Equal(t, http.StatusOK, served.resp.StatusCode, "a watch without a version is served")
}

func TestKubeServer_WatchErrorEndsTheStream(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	api.Create(nsName, cmName, nil)

	watch := openWatch(t, api, srv, watchPath)

	_, ok := watch.next(t)
	require.True(t, ok)

	// the error is the last frame: a write that follows it is not sent
	api.EmitError(nsName, cmName, http.StatusInternalServerError)
	api.SetKey(nsName, cmName, keyText, []byte("late\n"))

	got, ok := watch.next(t)
	require.True(t, ok)
	assert.Equal(t, "ERROR", got.Type)

	_, ok = watch.next(t)
	assert.False(t, ok)

	// the wrong API version is no watch
	wrong := openWatch(t, api, srv, "/api/v2/namespaces/flags/configmaps?watch=true&fieldSelector=metadata.name%3Dsets")
	assert.Equal(t, http.StatusNotFound, wrong.resp.StatusCode)

	// an error frame that wins does not use up the expiry
	api.ExpireNext()
	api.ErrorFrames(http.StatusInternalServerError)

	first := openWatch(t, api, srv, watchPath+"&resourceVersion=1")
	got, _ = first.next(t)
	assert.Equal(t, http.StatusInternalServerError, got.Object.Code)

	api.ErrorFrames(0)

	second := openWatch(t, api, srv, watchPath+"&resourceVersion=1")
	got, _ = second.next(t)
	assert.Equal(t, http.StatusGone, got.Object.Code, "the expiry waited for a stream that could have it")
}
