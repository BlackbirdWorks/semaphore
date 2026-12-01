package corehttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	bodyStarted  = `{"ready":true}`
	bodyEmpty    = `{"ready":true,"state":"empty"}`
	bodyDegraded = `{"ready":true,"state":"degraded"}`
)

// fakeStatus is a core status the test changes between the questions.
type fakeStatus struct {
	corehttp.NoWork

	st atomic.Pointer[relaycore.Status]
}

func (f *fakeStatus) Status() relaycore.Status { return *f.st.Load() }

func (f *fakeStatus) set(status *relaycore.Status) { f.st.Store(status) }

func runtimeStatus(snapshot, generation uint64, sets map[string]*flagruntime.FlagSetStatus,
	objects map[string]*flagruntime.ObjectStatus,
) *relaycore.Status {
	return &relaycore.Status{Bootstrapped: snapshot > 0, Source: relaycore.SourceStatus{Runtime: &flagruntime.Status{
		Snapshot: snapshot, Generation: generation, FlagSets: sets, Objects: objects,
	}}}
}

func serving() map[string]*flagruntime.FlagSetStatus {
	return map[string]*flagruntime.FlagSetStatus{"a": {Name: "a", State: flagruntime.StateServing}}
}

// probeBody is all that an answer of /readyz and /startupz may hold: the flag, the state and the reason (fixed words).
type probeBody struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
	Ready  bool   `json:"ready"`
}

// assertBasicProbeBody checks that the body holds nothing but the fields of probeBody (a field that is not there is
// rejected), that the words are the closed ones, and that no source name of the status leaks.
func assertBasicProbeBody(t *testing.T, body []byte, msg string) {
	t.Helper()

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()

	var got probeBody

	require.NoError(t, dec.Decode(&got), msg)

	if got.State != "" {
		assert.Contains(t, corehttp.ReadyStates(), got.State, msg)
	}

	if got.Reason != "" {
		assert.Contains(t, corehttp.Reasons(), got.Reason, msg)
	}

	assert.NotContains(t, string(body), "team-", msg)
}

// TestReadiness walks the state machine through every transition and every reason, with the exact answers.
func TestReadiness(t *testing.T) {
	t.Parallel()

	type step struct {
		status       *relaycore.Status
		name         string
		wantReadyBod string
		wantStartBod string
		wantReadyz   int
		wantStartz   int
		beginStop    bool
	}

	const (
		notReadyStarting = `{"ready":false,"reason":"starting"}`
		notReadyWaiting  = `{"ready":false,"reason":"waiting-for-flag-sets"}`
		notReadyStop     = `{"ready":false,"reason":"shutting-down"}`
	)

	degradedSet := map[string]*flagruntime.FlagSetStatus{"a": {Name: "a", State: flagruntime.StateDegraded}}
	pendingSet := map[string]*flagruntime.FlagSetStatus{"a": {Name: "a", State: flagruntime.StatePending}}
	staleObject := map[string]*flagruntime.ObjectStatus{"o": {Name: "o", State: flagruntime.ObjectStale}}
	okObject := map[string]*flagruntime.ObjectStatus{"o": {Name: "o", State: flagruntime.ObjectOK}}

	tests := []struct {
		name  string
		steps []step
	}{
		{"cold start without manifest then manifest", []step{
			{name: nameNoRuntime, status: &relaycore.Status{}, wantReadyz: 503, wantReadyBod: notReadyStarting,
				wantStartz: 503, wantStartBod: notReadyStarting},
			{name: "empty runtime", status: runtimeStatus(0, 0, nil, nil), wantReadyz: 503,
				wantReadyBod: notReadyStarting, wantStartz: 503, wantStartBod: notReadyStarting},
			{name: "first round ended without a swap (no admin keys)", status: &relaycore.Status{
				Bootstrapped: true, Source: runtimeStatus(0, 0, nil, nil).Source,
			}, wantReadyz: 503, wantReadyBod: notReadyWaiting, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "bootstrap applied", status: runtimeStatus(1, 0, nil, nil), wantReadyz: 503,
				wantReadyBod: notReadyWaiting, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "manifest with zero objects", status: runtimeStatus(2, 1, nil, nil), wantReadyz: 200,
				wantReadyBod: bodyEmpty, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "one flag set", status: runtimeStatus(3, 2, serving(), okObject), wantReadyz: 200,
				wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
		}},
		{
			"the sources that are waited for are not named",
			[]step{
				{
					name: "two sources are not listed yet",
					status: &relaycore.Status{
						Bootstrapped: true, Source: runtimeStatus(1, 0, nil, nil).Source,
						FlagSources: relaycore.FlagSourcesStatus{
							Data: flagdata.Status{Waiting: []string{"team-a/flagsets/", "team-b/"}},
						},
					},
					wantReadyz:   503,
					wantStartz:   200,
					wantStartBod: bodyStarted,
					wantReadyBod: notReadyWaiting,
				},
				{name: "listed", status: runtimeStatus(2, 1, serving(), okObject), wantReadyz: 200,
					wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
			},
		},
		{"cache directory restore is ready at once", []step{
			{name: "restored generation", status: runtimeStatus(1, 7, serving(), okObject), wantReadyz: 200,
				wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
		}},
		{"degraded and stale content never goes unready", []step{
			{name: "serving", status: runtimeStatus(2, 1, serving(), okObject), wantReadyz: 200,
				wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "stale object", status: runtimeStatus(2, 1, serving(), staleObject), wantReadyz: 200,
				wantReadyBod: bodyDegraded, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "degraded set", status: runtimeStatus(2, 1, degradedSet, okObject), wantReadyz: 200,
				wantReadyBod: bodyDegraded, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "pending set", status: runtimeStatus(2, 1, pendingSet, okObject), wantReadyz: 200,
				wantReadyBod: bodyDegraded, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "everything gone", status: runtimeStatus(2, 1, nil, nil), wantReadyz: 200,
				wantReadyBod: bodyEmpty, wantStartz: 200, wantStartBod: bodyStarted},
		}},
		{"once ready it stays ready", []step{
			{name: stateReady, status: runtimeStatus(2, 1, serving(), okObject), wantReadyz: 200,
				wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "generation reads zero again", status: runtimeStatus(2, 0, serving(), okObject),
				wantReadyz: 200, wantReadyBod: bodyServing, wantStartz: 200,
				wantStartBod: bodyStarted},
			{name: "no runtime reads again", status: &relaycore.Status{}, wantReadyz: 200,
				wantReadyBod: bodyEmpty, wantStartz: 200, wantStartBod: bodyStarted},
		}},
		{"an event accelerator that is down never makes the relay not ready", []step{
			{name: "the queue is unreachable", status: &relaycore.Status{
				Bootstrapped: true, Source: runtimeStatus(2, 1, serving(), okObject).Source,
				Accelerator: &eventaccel.Status{State: eventaccel.StateUnreachable, ReceiveErrors: 9},
			}, wantReadyz: 200, wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "the accelerator stopped", status: &relaycore.Status{
				Bootstrapped: true, Source: runtimeStatus(2, 1, serving(), okObject).Source,
				Accelerator: &eventaccel.Status{State: eventaccel.StateStopped},
			}, wantReadyz: 200, wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
		}},
		{"shutdown is first", []step{
			{name: stateReady, status: runtimeStatus(2, 1, serving(), okObject), wantReadyz: 200,
				wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "begin shutdown", status: runtimeStatus(2, 1, serving(), okObject), beginStop: true,
				wantReadyz: 503, wantReadyBod: notReadyStop, wantStartz: 200, wantStartBod: bodyStarted},
		}},
		{"shutdown before anything", []step{
			{name: "begin shutdown", status: &relaycore.Status{}, beginStop: true, wantReadyz: 503,
				wantReadyBod: notReadyStop, wantStartz: 503, wantStartBod: notReadyStarting},
		}},
		{"the core shutting down", []step{
			{name: "core shutdown", status: &relaycore.Status{ShuttingDown: true,
				Source: runtimeStatus(2, 1, serving(), okObject).Source}, wantReadyz: 503,
				wantReadyBod: notReadyStop, wantStartz: 200, wantStartBod: bodyStarted},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := &fakeStatus{}
			src.set(&relaycore.Status{})

			ready := corehttp.NewReadiness(src)

			for _, stp := range tt.steps {
				src.set(stp.status)

				if stp.beginStop {
					ready.BeginShutdown()
				}

				code, body := ready.Ready()
				got, err := json.Marshal(body)
				require.NoError(t, err, stp.name)
				assert.Equal(t, stp.wantReadyz, code, stp.name)
				assert.JSONEq(t, stp.wantReadyBod, string(got), stp.name)
				assertBasicProbeBody(t, got, stp.name)

				code, body = ready.Started()
				got, err = json.Marshal(body)
				require.NoError(t, err, stp.name)
				assert.Equal(t, stp.wantStartz, code, stp.name)
				assert.JSONEq(t, stp.wantStartBod, string(got), stp.name)
				assertBasicProbeBody(t, got, stp.name)
			}
		})
	}
}

// TestReadiness_ClosedLists pins the closed lists the docs repeat.
func TestReadiness_ClosedLists(t *testing.T) {
	t.Parallel()

	assert.Equal(
		t,
		[]string{"starting", "waiting-for-flag-sets", "waiting-for-segment-stores", "shutting-down"},
		corehttp.Reasons(),
	)
	assert.Equal(t, []string{"empty", "serving", stateDegraded}, corehttp.ReadyStates())
}

const (
	bodyWaitingStores = `{"ready":false,"reason":"waiting-for-segment-stores"}`
	storesDoc         = `version: 2
connections:
  first: {type: valkey, addresses: ["127.0.0.1:1"]}
  second: {type: valkey, addresses: ["127.0.0.1:1"]}
`
)

var errRefused = errors.New("dial refused")

// storeHandle is a connected store that serves nothing.
type storeHandle struct{}

func (storeHandle) Bind(segment.MissingKey, []flagruntime.BoundDefinition) (*flagruntime.Binding, error) {
	return &flagruntime.Binding{}, nil
}

func (storeHandle) Close() error { return nil }

// storeRig is a real set of connections whose dialers block on a channel until the test gives their outcome.
type storeRig struct {
	conns   *segmentstore.Connections
	entered chan string
	release map[string]chan error
	ready   *corehttp.Readiness
	src     *fakeStatus
	// dialers counts the dialer calls that have not returned.
	dialers sync.WaitGroup
}

func newStoreRig(t *testing.T, opts ...corehttp.ReadinessOption) *storeRig {
	t.Helper()

	cfg, err := bootstrap.Parse([]byte(storesDoc), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	rig := &storeRig{
		entered: make(chan string, 4), src: &fakeStatus{},
		release: map[string]chan error{"first": make(chan error, 1), "second": make(chan error, 1)},
	}

	dialers := map[string]segmentstore.Dialer{}

	for name, release := range rig.release {
		dialers[name] = func(ctx context.Context) (segmentstore.Handle, error) {
			rig.dialers.Add(1)
			defer rig.dialers.Done()

			rig.entered <- name

			select {
			case outcome := <-release:
				if outcome != nil {
					return nil, outcome
				}

				return storeHandle{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	rig.conns = segmentstore.NewConnections(cfg, segmentstore.Options{Dialers: dialers})
	rig.ready = corehttp.NewReadiness(rig.src, opts...)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		rig.conns.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
		rig.dialers.Wait()
	})

	return rig
}

// need binds a generation to the connection and waits for its first dial to start.
func (r *storeRig) need(t *testing.T, name string) {
	t.Helper()

	_, err := r.conns.Bind(name, segment.MissingNotMember, nil)
	require.NoError(t, err)
	require.Equal(t, name, <-r.entered)
}

// ask answers /readyz on a status whose stores are the live states of the connections.
func (r *storeRig) ask() (int, string) {
	status := runtimeStatus(2, 1, serving(), nil)
	status.Segments.Stores = r.conns.States()
	r.src.set(status)

	code, body := r.ready.Ready()

	got, err := json.Marshal(body)
	if err != nil {
		return code, err.Error()
	}

	return code, string(got)
}

// TestReadiness_SegmentStores: the relay is not ready while a store that the generation needs has no first dial
// outcome; a connected store and a failed one are both outcomes; a relay with no dynamic segment is ready at once.
func TestReadiness_SegmentStores(t *testing.T) {
	t.Parallel()

	tests := []struct {
		outcome   error
		name      string
		wantBody  string
		opts      []corehttp.ReadinessOption
		wantFirst int
		bind      bool
	}{
		{name: "blocked first dial then connected", bind: true, wantFirst: http.StatusServiceUnavailable,
			wantBody: bodyWaitingStores},
		{name: "blocked first dial then failed", bind: true, outcome: errRefused,
			wantFirst: http.StatusServiceUnavailable, wantBody: bodyWaitingStores},
		{name: "blocked first dial with the wait turned off", bind: true, opts: []corehttp.ReadinessOption{
			corehttp.WaitForSegmentStores(false),
		}, wantFirst: http.StatusOK, wantBody: bodyServing},
		{name: "no dynamic segment", bind: false, wantFirst: http.StatusOK, wantBody: bodyServing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newStoreRig(t, tt.opts...)

			if tt.bind {
				rig.need(t, "first")
			}

			code, body := rig.ask()
			assert.Equal(t, tt.wantFirst, code)
			assert.JSONEq(t, tt.wantBody, body)

			if !tt.bind {
				return
			}

			rig.release["first"] <- tt.outcome

			require.Eventually(t, func() bool {
				polled, _ := rig.ask()

				return polled == http.StatusOK
			}, waitBound, 20*time.Millisecond)

			code, body = rig.ask()
			assert.Equal(t, http.StatusOK, code)
			assert.JSONEq(t, bodyServing, body)
		})
	}
}

// TestReadiness_SegmentStoresLatch: once ready, a reload that adds a connection whose first dial blocks does not make
// the relay unready.
func TestReadiness_SegmentStoresLatch(t *testing.T) {
	t.Parallel()

	rig := newStoreRig(t)
	rig.need(t, "first")

	rig.release["first"] <- nil

	require.Eventually(t, func() bool {
		code, _ := rig.ask()

		return code == http.StatusOK
	}, waitBound, 20*time.Millisecond)

	rig.need(t, "second")

	code, body := rig.ask()
	assert.Equal(t, http.StatusOK, code)
	assert.JSONEq(t, bodyServing, body)
}
