package configmapstore_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// halfJitter makes the pauses 3/4 of their base: delay times (0.5 + 0.5 * 0.5). The length of a stream is fixed too.
const halfJitter = 0.5

// warnings returns the warnings that the watch logged.
func warnings(logs *slogutil.ObservedLogs) []slogutil.Entry {
	var out []slogutil.Entry

	for _, entry := range logs.All() {
		if entry.Level == slog.LevelWarn {
			out = append(out, entry)
		}
	}

	return out
}

// texts returns every line that the watch logged, with its attributes, as text.
func texts(logs *slogutil.ObservedLogs) []string {
	entries := logs.All()
	out := make([]string, 0, len(entries))

	for _, entry := range entries {
		out = append(out, entry.Message+" "+fmt.Sprint(entry.ContextMap()))
	}

	return out
}

// rig is a watch that the test steps: the pause between two streams waits for the test, and the events are a channel.
type rig struct {
	api     *kubefake.Server
	store   *configmapstore.Store
	logs    *slogutil.ObservedLogs
	events  chan struct{}
	waits   chan time.Duration
	proceed chan struct{}
	done    chan struct{}
	stop    context.CancelFunc
}

// startWatch runs the watch of a store on a fake that holds the ConfigMap. A pause waits for the test twice: it reports
// its length on waits and goes on when the test sends on proceed, so that the test arranges the server in between.
func startWatch(t *testing.T, mod func(*configmapstore.Config), prep ...func(*kubefake.Server)) *rig {
	t.Helper()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

	for _, arrange := range prep {
		arrange(api)
	}

	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	r := &rig{
		api: api, logs: logs, events: make(chan struct{}, 64), waits: make(chan time.Duration),
		proceed: make(chan struct{}), done: make(chan struct{}),
	}

	r.store = storeOn(t, srv.URL, func(cfg *configmapstore.Config) {
		cfg.Jitter = func() float64 { return halfJitter }
		cfg.Wait = func(ctx context.Context, d time.Duration, _ <-chan struct{}) error {
			select {
			case r.waits <- d:
			case <-ctx.Done():
				return context.Cause(ctx)
			}

			select {
			case <-r.proceed:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}

		if mod != nil {
			mod(cfg)
		}
	})

	ctx, stop := context.WithCancel(logctx.With(t.Context(), logger))
	r.stop = stop

	go func() {
		defer close(r.done)

		r.store.Watch(ctx, func() {
			select {
			case r.events <- struct{}{}:
			default:
			}
		})
	}()

	t.Cleanup(func() {
		stop()
		waitFor(t, r.done, "the watch ends")
	})

	return r
}

// waitBound bounds every wait of the tests for a signal; it is a failure bound, never a pause.
const waitBound = time.Minute

// waitFor waits for a signal for at most waitBound, and fails at the missing signal.
func waitFor(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()

	timer := time.NewTimer(waitBound)
	defer timer.Stop()

	select {
	case <-signal:
	case <-timer.C:
		require.FailNow(t, "overdue", what)
	}
}

// opened waits for the next stream to be open at the server.
func (r *rig) opened(t *testing.T) {
	t.Helper()

	waitFor(t, r.api.WatchOpened(), "a stream is open")
}

// event waits for the next change that the watch tells.
func (r *rig) event(t *testing.T) {
	t.Helper()

	waitFor(t, r.events, "an event")
}

// pause waits for the watch to pause, and returns the length of the pause: the watch is stopped at that point.
func (r *rig) pause(t *testing.T) time.Duration {
	t.Helper()

	timer := time.NewTimer(waitBound)
	defer timer.Stop()

	select {
	case d := <-r.waits:
		return d
	case <-timer.C:
		require.FailNow(t, "overdue", "a pause")
	}

	return 0
}

// resume ends the pause the watch is in.
func (r *rig) resume(t *testing.T) {
	t.Helper()

	timer := time.NewTimer(waitBound)
	defer timer.Stop()

	select {
	case r.proceed <- struct{}{}:
	case <-timer.C:
		require.FailNow(t, "overdue", "the watch could go on")
	}
}

// requestsOf returns the URIs of the watch requests the server saw.
func requestsOf(api *kubefake.Server) []string {
	var out []string

	for _, req := range api.Requests() {
		if strings.Contains(req.URI, "watch=true") {
			out = append(out, req.URI)
		}
	}

	return out
}

func TestConfigMapStore_Watch_Wire(t *testing.T) {
	t.Parallel()

	r := startWatch(t, func(cfg *configmapstore.Config) { cfg.TokenFile = writeFile(t, t.TempDir(), "token", planted) })
	r.opened(t)
	r.event(t) // the current state, the first event of a stream that has no version

	watches := requestsOf(r.api)
	require.Len(t, watches, 1)

	uri := watches[0]
	assert.Contains(t, uri, "/api/v1/namespaces/"+nsName+"/configmaps?")
	assert.Contains(t, uri, "watch=true")
	assert.Contains(t, uri, "fieldSelector=metadata.name%3D"+cmName, "one name: the role needs no list")
	assert.Contains(t, uri, "allowWatchBookmarks=true")
	assert.Contains(t, uri, "timeoutSeconds=450", "the stream is bounded, with the jitter of the config")
	assert.NotContains(t, uri, "resourceVersion", "the first stream starts at the current state")

	seen := r.api.Requests()
	assert.Equal(t, "Bearer "+planted, seen[0].Authorization)
	assert.Equal(t, "application/json", seen[0].Accept)

	status := r.store.WatchStatus()
	assert.Equal(t, configmapstore.WatchWatching, status.State)
	assert.Equal(t, uint64(1), status.Streams)
	assert.Equal(t, uint64(1), status.Events)
}

func TestConfigMapStore_Watch_Changes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change    func(*kubefake.Server)
		wantErr   error
		name      string
		wantValue string
	}{
		{
			name: "a key is changed",
			change: func(api *kubefake.Server) {
				api.SetKey(nsName, cmName, keyFlags, []byte("flags: [a]\n"))
			},
			wantValue: "flags: [a]\n",
		},
		{
			name:    "a key is deleted",
			change:  func(api *kubefake.Server) { api.RemoveKey(nsName, cmName, keyFlags) },
			wantErr: objectstore.ErrNotFound,
		},
		{
			name:    "the ConfigMap is deleted",
			change:  func(api *kubefake.Server) { api.DeleteConfigMap(nsName, cmName) },
			wantErr: configmapstore.ErrConfigMapMissing,
		},
		{
			name: "the ConfigMap is replaced",
			change: func(api *kubefake.Server) {
				api.Create(nsName, cmName, map[string]string{keyFlags: "flags: [b]\n"})
			},
			wantValue: "flags: [b]\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, nil)
			r.opened(t)
			r.event(t)

			// the owner answers the first event with a pass: a read
			_, err := read(t.Context(), r.store, keyFlags, "")
			require.NoError(t, err)

			tt.change(r.api)
			r.event(t)

			// the pass that the event asks for sees the change at once: a deletion is gone, a write is the new value
			got, err := read(t.Context(), r.store, keyFlags, "")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, string(got.Bytes))
			assert.Equal(t, uint64(2), r.store.WatchStatus().Events)
		})
	}
}

// TestConfigMapStore_Watch_NewestWins: an event of a version that the last read holds or passed is no news, and the
// state is always the newest: the watch carries none.
func TestConfigMapStore_Watch_NewestWins(t *testing.T) {
	t.Parallel()

	r := startWatch(t, nil)
	r.opened(t)
	r.event(t)

	r.api.SetKey(nsName, cmName, keyFlags, []byte("flags: [new]\n"))
	r.event(t)

	_, err := read(t.Context(), r.store, keyFlags, "")
	require.NoError(t, err)

	// events that arrive late, in the order of the stream, with the data of an older state
	r.api.Emit(nsName, cmName, "MODIFIED", "1", map[string]string{keyFlags: "flags: [old]\n"})
	r.api.Emit(
		nsName,
		cmName,
		"ADDED",
		r.api.ResourceVersion(nsName, cmName),
		map[string]string{keyFlags: "flags: [same]\n"},
	)
	r.api.SetKey(nsName, cmName, keyFlags, []byte("flags: [newest]\n"))
	r.event(t) // the stream is in order: the two late events were read before this one

	got, err := read(t.Context(), r.store, keyFlags, "")
	require.NoError(t, err)

	assert.Equal(t, "flags: [newest]\n", string(got.Bytes))
	assert.Equal(
		t,
		uint64(3),
		r.store.WatchStatus().Events,
		"the first state, the write and the newest: no late event counts",
	)
}

func TestConfigMapStore_Watch_Reconnect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// cut ends the stream the way the row says; it returns the resourceVersion the next stream must ask for.
		cut        func(*kubefake.Server) string
		name       string
		wantResume bool
		wantExpiry bool
	}{
		{
			name: "the server ends the stream",
			cut: func(api *kubefake.Server) string {
				api.CloseWatches()

				return api.ResourceVersion(nsName, cmName)
			},
			wantResume: true,
		},
		{
			name: "a bookmark moves the point to resume from",
			cut: func(api *kubefake.Server) string {
				api.SkipVersions(1000)
				api.Emit(nsName, cmName, "BOOKMARK", "900", nil)
				api.CloseWatches()

				return "900"
			},
			wantResume: true,
		},
		{
			name: "the version is too old",
			cut: func(api *kubefake.Server) string {
				api.ExpireNext()
				api.CloseWatches()

				return api.ResourceVersion(nsName, cmName)
			},
			wantResume: true, // it asks, and is told that the version is gone
			wantExpiry: true,
		},
		{
			name: "an error event",
			cut: func(api *kubefake.Server) string {
				api.EmitError(nsName, cmName, 500)

				return api.ResourceVersion(nsName, cmName)
			},
			wantResume: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, nil)
			r.opened(t)
			r.event(t)

			wantVersion := tt.cut(r.api)

			// the watch has seen the end of the stream and waits: a change now is not lost, the next stream asks from
			// the version of the last event
			assert.Equal(t, 750*time.Millisecond, r.pause(t), "the first pause is the base of 1 s, with the jitter")
			r.api.SetKey(nsName, cmName, keyFlags, []byte("flags: [while-down]\n"))
			r.resume(t)
			r.opened(t)

			watches := requestsOf(r.api)
			require.Len(t, watches, 2)

			if tt.wantResume {
				assert.Contains(t, watches[1], "resourceVersion="+wantVersion)
			}

			if tt.wantExpiry {
				// the 410 event ended that stream; the one after it starts at the current state
				r.pause(t)
				r.resume(t)
				r.opened(t)

				watches = requestsOf(r.api)
				require.Len(t, watches, 3)
				assert.NotContains(t, watches[2], "resourceVersion", "an expired version: start at the current state")
			}

			r.event(t) // the change of the down time is told by the new stream

			got, err := read(t.Context(), r.store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, "flags: [while-down]\n", string(got.Bytes))
			assert.Empty(t, warnings(r.logs), "a stream that ends is the normal life of a watch")
		})
	}
}

func TestConfigMapStore_Watch_Denied(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantReason string
		status     int
	}{
		{name: "a 403", status: 403, wantReason: configmapstore.WatchReasonForbidden},
		{name: "unauthorized", status: 401, wantReason: configmapstore.WatchReasonUnauthorized},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, func(cfg *configmapstore.Config) {
				cfg.TokenFile = writeFile(t, t.TempDir(), "token", planted)
			}, func(api *kubefake.Server) { api.FailWatch(tt.status) })

			// three refused attempts: one warning, each pause the long one, the reads going on
			for attempt := range 3 {
				assert.Equal(t, 225*time.Second, r.pause(t), "5 minutes, with the jitter: not a loop")

				status := r.store.WatchStatus()
				assert.Equal(t, configmapstore.WatchPollingOnly, status.State)
				assert.Equal(t, tt.wantReason, status.Reason)

				got, err := read(t.Context(), r.store, keyFlags, "")
				require.NoError(t, err, "the polling is not touched")
				assert.Equal(t, bodyFlags, string(got.Bytes))

				if attempt < 2 {
					r.resume(t) // the third pause is where the test fixes the role
				}
			}

			warned := warnings(r.logs)
			require.Len(t, warned, 1)
			assert.Contains(t, warned[0].Message, "the role needs get and watch")
			assert.Equal(t, tt.wantReason, warned[0].ContextMap()["reason"])

			for _, line := range texts(r.logs) {
				assert.NotContains(t, line, planted)
			}

			// the role is fixed: the next attempt watches, and says so
			r.api.FailWatch(0)
			r.resume(t)
			r.opened(t)
			r.api.SetKey(nsName, cmName, keyFlags, []byte("flags: [fixed]\n"))
			r.event(t) // the stream is open, and tells

			status := r.store.WatchStatus()
			assert.Equal(
				t,
				uint64(1),
				status.Events,
				"the state at the start was read already: the one event is the update",
			)
			assert.Equal(t, configmapstore.WatchWatching, status.State)
			assert.Empty(t, status.Reason)
		})
	}
}

func TestConfigMapStore_Watch_Unavailable(t *testing.T) {
	t.Parallel()

	r := startWatch(t, func(cfg *configmapstore.Config) { cfg.Jitter = func() float64 { return 1 } },
		func(api *kubefake.Server) { api.FailWatch(503) })

	// the pauses grow: 1 s, 2 s, 4 s; one warning
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		assert.Equal(t, want, r.pause(t))

		status := r.store.WatchStatus()
		assert.Equal(t, configmapstore.WatchRetrying, status.State)
		assert.Equal(t, configmapstore.WatchReasonUnavailable, status.Reason)

		if i < 2 {
			r.resume(t) // the third pause is where the test brings the API server back
		}
	}

	assert.Len(t, warnings(r.logs), 1, "one line for the outage, not one for each attempt")

	// the API server is back: the watch is open again and the pauses start from the base
	r.api.FailWatch(0)
	r.resume(t)
	r.opened(t)
	r.api.SetKey(nsName, cmName, keyFlags, []byte("flags: [back]\n"))
	r.event(t)
	assert.Equal(t, configmapstore.WatchWatching, r.store.WatchStatus().State)

	r.api.CloseWatches()
	assert.Equal(t, time.Second, r.pause(t), "the failures were forgotten")
}

func TestConfigMapStore_Watch_Shutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		end  func(*rig)
		name string
	}{
		{name: "the context ends", end: func(r *rig) { r.stop() }},
		{name: "the store is closed", end: func(r *rig) { require.NoError(t, r.store.Close(context.Background())) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, nil)
			r.opened(t)
			r.event(t)
			assert.Equal(t, 1, r.api.Watches())

			tt.end(r)

			waitFor(t, r.done, "the stream is aborted and Watch returns")

			assert.Equal(t, configmapstore.WatchStopped, r.store.WatchStatus().State)
		})
	}
}

func TestConfigMapStore_Watch_AfterClose(t *testing.T) {
	t.Parallel()

	_, srv := startAPI(t)
	store := storeOn(t, srv.URL, nil)

	require.NoError(t, store.Close(t.Context()))

	done := make(chan struct{})

	go func() {
		defer close(done)

		store.Watch(t.Context(), func() {})
	}()

	<-done // a closed store watches nothing

	assert.Equal(t, configmapstore.WatchStarting, store.WatchStatus().State)
}

func TestConfigMapStore_WatchStatus_Starting(t *testing.T) {
	t.Parallel()

	_, srv := startAPI(t)
	store := storeOn(t, srv.URL, nil)

	assert.Equal(t, configmapstore.WatchStatus{State: configmapstore.WatchStarting}, store.WatchStatus())
}

// TestConfigMapStore_Watch_DeniedEvent: the server may refuse in the stream, with an error event that has the status.
func TestConfigMapStore_Watch_DeniedEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantReason string
		code       int
	}{
		{name: "a 403 event", code: 403, wantReason: configmapstore.WatchReasonForbidden},
		{name: "a 401 event", code: 401, wantReason: configmapstore.WatchReasonUnauthorized},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := startWatch(t, nil)
			r.opened(t)
			r.event(t)

			r.api.EmitError(nsName, cmName, tt.code)

			assert.Equal(t, 225*time.Second, r.pause(t), "the long pause of a refused watch")

			status := r.store.WatchStatus()
			assert.Equal(t, configmapstore.WatchPollingOnly, status.State)
			assert.Equal(t, tt.wantReason, status.Reason)
			assert.Len(t, warnings(r.logs), 1)
		})
	}
}

// TestConfigMapStore_Watch_GoneOnOpen: a 410 as the answer to the request starts the next stream at the current state.
func TestConfigMapStore_Watch_GoneOnOpen(t *testing.T) {
	t.Parallel()

	r := startWatch(t, nil)
	r.opened(t)
	r.event(t)

	r.api.CloseWatches()
	r.pause(t)
	r.api.FailWatch(410)
	r.resume(t) // the stream that asks for the last version is answered 410

	assert.Equal(t, 750*time.Millisecond, r.pause(t), "a failure: the first pause of the backoff")
	r.api.FailWatch(0)
	r.resume(t)
	r.opened(t)

	watches := requestsOf(r.api)
	require.Len(t, watches, 3)
	assert.Contains(t, watches[1], "resourceVersion=")
	assert.NotContains(t, watches[2], "resourceVersion", "the expired version is not asked for again")
}

// TestConfigMapStore_Watch_OpaqueVersions: a version that is no number is later than any other value.
func TestConfigMapStore_Watch_OpaqueVersions(t *testing.T) {
	t.Parallel()

	r := startWatch(t, nil)
	r.opened(t)
	r.event(t)

	r.api.Emit(nsName, cmName, "MODIFIED", "opaque-a", nil)
	r.event(t)

	assert.Equal(t, uint64(2), r.store.WatchStatus().Events)
}

// TestConfigMapStore_Watch_Timer: without a Wait in the config the pause is a timer that ends with the context.
func TestConfigMapStore_Watch_Timer(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})
	api.FailWatch(503)

	store := storeOn(t, srv.URL, nil)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		store.Watch(ctx, func() {})
	}()

	require.Eventually(t, func() bool {
		return store.WatchStatus().State == configmapstore.WatchRetrying
	}, time.Minute, time.Millisecond)

	stop()
	<-done

	assert.Equal(t, configmapstore.WatchStopped, store.WatchStatus().State)
}

// TestNewConfigMapStore_Kubeconfig_ServerScheme: client-go reads a server with no scheme as plain http and leaves out
// the credentials: it is refused, for any host, with the context in the message and none of the credentials.
func TestNewConfigMapStore_Kubeconfig_ServerScheme(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		server string
	}{
		{name: "a host and a port", server: "kube.example.test:6443"},
		{name: "a loopback host and a port", server: "localhost:6443"},
		{name: "an address with no port", server: "10.1.2.3"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := kubeconfigOf(
				t,
				kubeCtx,
				clusterOf("c", tt.server, ""),
				userOf("u", planted),
				[3]string{kubeCtx, "c", "u"},
			)

			_, err := onKubeconfig(t, path, "", nil)
			require.ErrorIs(t, err, configmapstore.ErrKubeconfigInvalid)
			require.ErrorIs(t, err, configmapstore.ErrServerScheme)
			assert.Contains(t, err.Error(), `context "`+kubeCtx+`"`)
			assert.NotContains(t, err.Error(), planted)
		})
	}
}

// TestConfigMapStore_Kubeconfig_ProxyKeepsLoopbackRule: a proxy-url in the file cannot take a plain http request to
// another host: the dial of the relay refuses every address that is not loopback, the proxy included.
func TestConfigMapStore_Kubeconfig_ProxyKeepsLoopbackRule(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

	path := kubeconfigOf(
		t,
		kubeCtx,
		clusterOf("c", srv.URL, "")+"    proxy-url: http://203.0.113.9:3128\n",
		userOf("u", "t"),
		[3]string{kubeCtx, "c", "u"},
	)

	store, err := onKubeconfig(t, path, "", nil)
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, "")
	require.Error(t, err, "the proxy is not loopback: the dial is refused")
	assert.Empty(t, api.Requests(), "nothing reached the API server")
}

// TestConfigMapStore_Watch_ErrorFrames: a server that answers every stream with an error frame is not asked once a
// second for ever: the pause grows, one warning, state retrying.
func TestConfigMapStore_Watch_ErrorFrames(t *testing.T) {
	t.Parallel()

	r := startWatch(t, nil, func(api *kubefake.Server) { api.ErrorFrames(500) })

	for _, want := range []time.Duration{750 * time.Millisecond, 1500 * time.Millisecond, 3 * time.Second} {
		assert.Equal(t, want, r.pause(t))
		assert.Equal(t, configmapstore.WatchRetrying, r.store.WatchStatus().State)

		if want < 3*time.Second {
			r.resume(t)
		}
	}

	assert.Len(t, warnings(r.logs), 1)

	r.api.ErrorFrames(0)
	r.resume(t)
	r.opened(t)
}

// TestConfigMapStore_Watch_StuckVersion: a version that the server never reaches (a 504 for a too large version) is
// given up after three failed streams: the fourth starts at the current state.
func TestConfigMapStore_Watch_StuckVersion(t *testing.T) {
	t.Parallel()

	r := startWatch(t, nil)
	r.opened(t)
	r.event(t)

	r.api.CloseWatches()
	r.pause(t)
	r.api.FailResume(504)
	r.resume(t)

	for range 3 {
		r.pause(t)
		r.resume(t)
	}

	r.opened(t)

	watches := requestsOf(r.api)
	require.Len(t, watches, 5)

	for _, uri := range watches[1:4] {
		assert.Contains(t, uri, "resourceVersion=")
	}

	assert.NotContains(t, watches[4], "resourceVersion", "after three failures: the current state")
}

// TestConfigMapStore_Get_StaleRead: an older version of the same ConfigMap is not applied, unless the cluster really
// went back; another object (a new uid) is always new.
func TestConfigMapStore_Get_StaleRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// versions are the versions the same ConfigMap is served at, one read each.
		versions []int
		// wantStale are the reads that fail with ErrStaleRead.
		wantStale []bool
		wantWarn  bool
		recreate  bool
	}{
		{
			name:      "an older version once, then a newer",
			versions:  []int{12, 11, 13},
			wantStale: []bool{false, true, false},
		},
		{
			name: "the same older version three times: the cluster went back", versions: []int{12, 11, 11, 11},
			wantStale: []bool{false, true, true, false}, wantWarn: true,
		},
		{name: "equal versions", versions: []int{12, 12}, wantStale: []bool{false, false}},
		{
			name: "made again at a lower version", versions: []int{50}, recreate: true,
			wantStale: []bool{false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

			store := storeOn(t, srv.URL, nil)
			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := logctx.With(t.Context(), logger)

			stale := uint64(0)

			for i, version := range tt.versions {
				api.SetVersion(nsName, cmName, version)

				_, err := read(ctx, store, keyFlags, "")

				if tt.wantStale[i] {
					require.ErrorIs(t, err, configmapstore.ErrStaleRead, "read %d", i)

					fetchErr, ok := errorAs(err)
					require.True(t, ok)
					assert.True(t, fetchErr.Retryable)

					stale++

					continue
				}

				require.NoError(t, err, "read %d", i)
			}

			if tt.recreate {
				api.Create(nsName, cmName, map[string]string{keyFlags: "new object\n"}) // a lower version, another uid

				got, err := read(ctx, store, keyFlags, "")
				require.NoError(t, err, "a new uid is new at once")
				assert.Equal(t, "new object\n", string(got.Bytes))
			}

			assert.Equal(t, stale, store.WatchStatus().StaleReads)
			assert.Equal(t, tt.wantWarn, len(warnings(logs)) == 1)
			assert.LessOrEqual(t, len(warnings(logs)), 1)
		})
	}
}

func TestConfigMapStore_Kubeconfig_InsecureTLS(t *testing.T) {
	t.Parallel()

	api, srv, _ := startTLS(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: "insecure\n"})

	secure := kubeconfigOf(t, kubeCtx, clusterOf("c", srv.URL, ""), userOf("u", "t"), [3]string{kubeCtx, "c", "u"})
	skipped := kubeconfigOf(
		t,
		kubeCtx,
		clusterOf("c", srv.URL, "")+"    insecure-skip-tls-verify: true\n",
		userOf("u", "t"),
		[3]string{kubeCtx, "c", "u"},
	)

	store, err := onKubeconfig(t, secure, "", nil)
	require.NoError(t, err)
	assert.False(t, store.InsecureTLS())

	store, err = onKubeconfig(t, skipped, "", nil)
	require.NoError(t, err)
	assert.True(t, store.InsecureTLS())

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err, "the certificate is not checked")
	assert.Equal(t, "insecure\n", string(got.Bytes))
}

// TestConfigMapStore_Get_StaleOverlap: a read that was slow, and answers an older version of the ConfigMap after a
// newer read has ended, is a stale read as well: the state served stays the newest, however many laggards there are,
// and laggards never add up to a go-back.
func TestConfigMapStore_Get_StaleOverlap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		laggards  int
		wantStale uint64
	}{
		{name: "one lagging read", laggards: 1, wantStale: 1},
		{name: "three lagging reads do not force a go-back", laggards: 3, wantStale: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: "twelve\n"})
			api.SetVersion(nsName, cmName, 12)

			store := storeOn(t, srv.URL, nil)
			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := logctx.With(t.Context(), logger)

			got, err := read(ctx, store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, "twelve\n", string(got.Bytes))

			// the lagging answer: version 11, "old". Its response is held half way, on a channel the test owns
			api.SetKey(nsName, cmName, keyFlags, []byte("old\n"))
			api.SetVersion(nsName, cmName, 11)

			entered, release := make(chan struct{}, tt.laggards), make(chan struct{})

			api.Stall(func(ctx context.Context) error {
				entered <- struct{}{}

				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return context.Cause(ctx)
				}
			})

			answers := make(chan error, tt.laggards)
			contents := make(chan string, tt.laggards)

			for range tt.laggards {
				// the lanes of the change source read at the same time
				go func() {
					obj, readErr := read(ctx, store, keyFlags, "")

					contents <- string(obj.Bytes)

					answers <- readErr
				}()
			}

			for range tt.laggards {
				<-entered
			}

			api.Stall(nil)

			// meanwhile a read of version 13 starts and ends
			api.SetKey(nsName, cmName, keyFlags, []byte("thirteen\n"))
			api.SetVersion(nsName, cmName, 13)

			got, err = read(ctx, store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, "thirteen\n", string(got.Bytes))

			// the held reads return, with version 11: refused, with nothing of the old content
			close(release)

			for range tt.laggards {
				readErr := <-answers
				require.ErrorIs(t, readErr, configmapstore.ErrStaleRead)

				fetchErr, ok := errorAs(readErr)
				require.True(t, ok)
				assert.True(t, fetchErr.Retryable)
				assert.Empty(t, <-contents, "no content with a refused read")
			}

			assert.Equal(t, tt.wantStale, store.WatchStatus().StaleReads)
			assert.Empty(t, warnings(logs), "laggards are no go-back")

			got, err = read(ctx, store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, "thirteen\n", string(got.Bytes), "the newest state is still the one served")
		})
	}
}

// TestConfigMapStore_Get_StaleOverlapRecreated: a read of the old ConfigMap that was held while it was deleted and
// made again answers after the new one was applied: another uid does not make it new, it began before.
func TestConfigMapStore_Get_StaleOverlapRecreated(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: "first object\n"})

	store := storeOn(t, srv.URL, nil)

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	entered, release := make(chan struct{}, 1), make(chan struct{})

	api.Stall(func(ctx context.Context) error {
		entered <- struct{}{}

		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})

	answer := make(chan error, 1)
	content := make(chan string, 1)

	go func() {
		obj, readErr := read(t.Context(), store, keyFlags, "")

		content <- string(obj.Bytes)

		answer <- readErr
	}()

	<-entered
	api.Stall(nil)

	// deleted and made again, and the new object is read and applied meanwhile
	api.DeleteConfigMap(nsName, cmName)
	api.Create(nsName, cmName, map[string]string{keyFlags: "second object\n"})

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, "second object\n", string(got.Bytes))

	close(release)

	require.ErrorIs(t, <-answer, configmapstore.ErrStaleRead)
	assert.Empty(t, <-content, "no content of the deleted object")
	assert.Equal(t, uint64(1), store.WatchStatus().StaleReads)

	got, err = read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, "second object\n", string(got.Bytes), "the served state stays the new object")
}
