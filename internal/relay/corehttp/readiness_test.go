package corehttp_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	bodyStarted  = `{"ready":true}`
	bodyEmpty    = `{"ready":true,"state":"empty"}`
	bodyDegraded = `{"ready":true,"state":"degraded"}`
	// slowSets is a source that has not answered in the tests of the first pull.
	slowSets = "slow/sets/"
)

// TestReadiness walks the state machine through every transition and every reason, with the exact answers.
const (
	reasonDenied = "access-denied"
	otherSource  = "other/"
)

const (
	bodyWaitingStores = `{"ready":false,"reason":"waiting-for-segment-stores"}`
	storesDoc         = `version: 2
connections:
  first: {type: valkey, addresses: ["127.0.0.1:1"]}
  second: {type: valkey, addresses: ["127.0.0.1:1"]}
`
)

const (
	bodyServing = `{"ready":true,"state":"serving"}`
	bodyWaiting = `{"ready":false,"reason":"waiting-for-flag-sets"}`
)

var errRefused = errors.New("dial refused")

var errVeto = errors.New("vetoed by the test")

// fakeStatus is a core status the test changes between the questions.
type fakeStatus struct {
	corehttp.NoWork

	st atomic.Pointer[relaycore.Status]
}

// probeBody is all that an answer of /readyz and /startupz may hold: the flag, the state and the reason (fixed words).
type probeBody struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
	Ready  bool   `json:"ready"`
}

// storeHandle is a connected store that serves nothing.
type storeHandle struct{}

// storeRig is a real set of connections whose dialers block on a channel until the test gives their outcome. The retry
// is fast, so that a dial of a retry starts while the test ends: the cleanup must join it.
type storeRig struct {
	conns   *segmentstore.Connections
	entered chan string
	release map[string]chan error
	ready   *corehttp.Readiness
	src     *fakeStatus
}

// discardApplier takes generations and builds nothing.
type discardApplier struct{}

func (discardApplier) Submit(*flagruntime.Content) {}

func (f *fakeStatus) Status() relaycore.Status { return *f.st.Load() }

func (f *fakeStatus) set(status *relaycore.Status) { f.st.Store(status) }

func runtimeStatus(snapshot, generation uint64, sets map[string]*flagruntime.FlagSetStatus,
	objects map[string]*flagruntime.ObjectStatus,
) *relaycore.Status {
	return &relaycore.Status{Bootstrapped: snapshot > 0, Source: relaycore.SourceStatus{Runtime: &flagruntime.Status{
		Snapshot: snapshot, Generation: generation, FlagSets: sets, Objects: objects,
	}}, FlagSources: relaycore.FlagSourcesStatus{Data: flagdata.Status{Ready: generation > 0, Generation: generation}}}
}

// withData sets the flag data of a status.
func withData(status *relaycore.Status, data *flagdata.Status) *relaycore.Status {
	status.FlagSources.Data = *data

	return status
}

// withRound sets the generation of the last round of the engine in a status.
func withRound(status *relaycore.Status, generation uint64) *relaycore.Status {
	status.Source.Round.Generation = generation

	return status
}

func serving() map[string]*flagruntime.FlagSetStatus {
	return map[string]*flagruntime.FlagSetStatus{"a": {Name: "a", State: flagruntime.StateServing}}
}

// assertBasicProbeBody checks that the body holds nothing but the fields of probeBody (a field that is not there is
// rejected), that the words are the closed ones, and that no source name of the status leaks.
func assertBasicProbeBody(t *testing.T, body []byte, msg string) {
	t.Helper()

	var got probeBody

	require.NoError(t, json.Unmarshal(body, &got, jsonkit.Strict()), msg)

	if got.State != "" {
		assert.Contains(t, corehttp.ReadyStates(), got.State, msg)
	}

	if got.Reason != "" {
		assert.Contains(t, corehttp.Reasons(), got.Reason, msg)
	}

	assert.NotContains(t, string(body), "team-", msg)
}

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
		notReadyUnread   = `{"ready":false,"reason":"flag-source-unread"}`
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
		{
			"the first pull ends with a source that has not answered, which is added to the status",
			[]step{
				{name: "one source is served, the other has not answered", status: withData(
					runtimeStatus(2, 1, serving(), okObject),
					&flagdata.Status{
						Generation: 1,
						Waiting:    []string{slowSets},
						Incomplete: []flagdata.IncompleteSource{{Source: slowSets}},
					},
				), wantReadyz: 503, wantReadyBod: notReadyWaiting, wantStartz: 200, wantStartBod: bodyStarted},
				{name: "the source failed its first read: it has reported, and was not read", status: withData(
					runtimeStatus(2, 1, serving(), okObject),
					&flagdata.Status{
						Generation: 1,
						Incomplete: []flagdata.IncompleteSource{{Source: slowSets, Reason: reasonDenied}},
						Unread:     []flagdata.IncompleteSource{{Source: slowSets, Reason: reasonDenied}},
					},
				), wantReadyz: 503, wantReadyBod: notReadyUnread, wantStartz: 200, wantStartBod: bodyStarted},
				{name: "the start bound passed: still not ready, the process stops", status: withData(
					runtimeStatus(2, 1, serving(), okObject),
					&flagdata.Status{
						StartTimedOut: true, Generation: 1,
						Incomplete: []flagdata.IncompleteSource{{Source: slowSets, Reason: reasonDenied}},
						Unread:     []flagdata.IncompleteSource{{Source: slowSets, Reason: reasonDenied}},
					},
				), wantReadyz: 503, wantReadyBod: notReadyUnread, wantStartz: 200, wantStartBod: bodyStarted},
				{
					name: "one source failed its first read and another has not reported: the failure names the reason",
					status: withData(
						runtimeStatus(2, 1, serving(), okObject),
						&flagdata.Status{
							Generation: 1, Waiting: []string{otherSource},
							Incomplete: []flagdata.IncompleteSource{{Source: slowSets}, {Source: otherSource}},
							Unread:     []flagdata.IncompleteSource{{Source: slowSets, Reason: "refused"}},
						},
					),
					wantReadyz:   503,
					wantReadyBod: notReadyUnread,
					wantStartz:   200,
					wantStartBod: bodyStarted,
				},
				{
					name: "a source that was read fails later and another has not reported: only waiting",
					status: withData(
						runtimeStatus(2, 1, serving(), okObject),
						&flagdata.Status{
							Generation: 1, Waiting: []string{otherSource},
							Incomplete: []flagdata.IncompleteSource{{Source: slowSets}, {Source: otherSource}},
						},
					),
					wantReadyz:   503,
					wantReadyBod: notReadyWaiting,
					wantStartz:   200,
					wantStartBod: bodyStarted,
				},
				{name: "the source answers", status: runtimeStatus(3, 2, serving(), okObject), wantReadyz: 200,
					wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
				{name: "a source is added: it is a problem, and the relay stays ready", status: withData(
					runtimeStatus(3, 2, serving(), okObject),
					&flagdata.Status{
						Ready: true, Generation: 2, Waiting: []string{"new/sets/"},
						Incomplete: []flagdata.IncompleteSource{{Source: "new/sets/"}},
					},
				), wantReadyz: 200, wantReadyBod: bodyDegraded, wantStartz: 200, wantStartBod: bodyStarted},
			},
		},
		{"the relay is ready when the engine decided the last generation, applied or not", []step{
			{name: "the engine has not decided the last generation", status: withData(
				runtimeStatus(2, 1, serving(), okObject), &flagdata.Status{Ready: true, Generation: 2},
			), wantReadyz: 503, wantReadyBod: notReadyWaiting, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "the engine rejected it: the generation before is served", status: withRound(withData(
				runtimeStatus(2, 1, serving(), okObject), &flagdata.Status{Ready: true, Generation: 2},
			), 2), wantReadyz: 200, wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
		}},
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
				FlagSources: runtimeStatus(2, 1, serving(), okObject).FlagSources,
				Accelerator: &eventaccel.Status{State: eventaccel.StateUnreachable, ReceiveErrors: 9},
			}, wantReadyz: 200, wantReadyBod: bodyServing, wantStartz: 200, wantStartBod: bodyStarted},
			{name: "the accelerator stopped", status: &relaycore.Status{
				Bootstrapped: true, Source: runtimeStatus(2, 1, serving(), okObject).Source,
				FlagSources: runtimeStatus(2, 1, serving(), okObject).FlagSources,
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
				got, err := json.Marshal(body, jsonkit.Wire())
				require.NoError(t, err, stp.name)
				assert.Equal(t, stp.wantReadyz, code, stp.name)
				assert.JSONEq(t, stp.wantReadyBod, string(got), stp.name)
				assertBasicProbeBody(t, got, stp.name)

				code, body = ready.Started()
				got, err = json.Marshal(body, jsonkit.Wire())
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
		[]string{
			"starting",
			"waiting-for-flag-sets",
			"flag-source-unread",
			"waiting-for-segment-stores",
			"waiting-for-snapshot-segments",
			"waiting-for-connections",
			"shutting-down",
		},
		corehttp.Reasons(),
	)
	assert.Equal(t, []string{"empty", "serving", stateDegraded}, corehttp.ReadyStates())
}

func (storeHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{}, nil
}

func (storeHandle) Close() error { return nil }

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

	rig.conns = segmentstore.NewConnections(
		cfg,
		&segmentstore.Options{Dialers: dialers, RetryInterval: time.Millisecond},
	)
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

		// the dialer calls that Run left behind (a retry that started as the test ended) are joined by the connections
		// themselves: a count kept in the dialer would be raised by the goroutine that this wait is racing with
		joined, endJoin := context.WithTimeout(context.WithoutCancel(t.Context()), waitBound)
		defer endJoin()

		assert.NoError(t, rig.conns.Shutdown(joined), "a dialer call did not return")
	})

	return rig
}

// need binds a generation to the connection and waits for its first dial to start.
func (r *storeRig) need(t *testing.T, name string) {
	t.Helper()

	_, err := r.conns.Bind(name, nil)
	require.NoError(t, err)
	require.Equal(t, name, <-r.entered)
}

// ask answers /readyz on a status whose stores are the live states of the connections.
func (r *storeRig) ask() (int, string) {
	status := runtimeStatus(2, 1, serving(), nil)
	status.Segments.Stores = r.conns.States()
	r.src.set(status)

	code, body := r.ready.Ready()

	got, err := json.Marshal(body, jsonkit.Wire())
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

// The start deadline ends the wait for the segment stores: a store whose first dial is pending (it began after the
// deadline, because the generation that needs it was built late) does not keep /readyz at 503 once the start timed out,
// and it does before.
func TestReadiness_StartTimeoutEndsTheWaitForStores(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		startTimedOut bool
		wantCode      int
	}{
		{name: "before the deadline: the first dial is waited for", wantCode: http.StatusServiceUnavailable},
		{name: "after the deadline: it is not", startTimedOut: true, wantCode: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status := withData(runtimeStatus(1, 1, serving(), nil),
				&flagdata.Status{Ready: true, Generation: 1, StartTimedOut: tt.startTimedOut})
			status.Segments.Stores = []segmentstore.ConnectionState{{Name: "cache", FirstDialPending: true}}

			src := &fakeStatus{}
			src.set(status)

			code, _ := corehttp.NewReadiness(src).Ready()
			assert.Equal(t, tt.wantCode, code)
		})
	}
}

// The pass of the read that the start deadline cut, handled before the timer of the bound, ends the wait for the
// segment stores as the timer itself does.
func TestReadiness_CutReadFirstEndsTheWaitForStores(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		bound    time.Duration // from now to the start deadline when the pass is handled
		wantCode int
	}{
		{name: "a first pull before the deadline: the dial is waited for", bound: time.Minute,
			wantCode: http.StatusServiceUnavailable},
		{name: "a first pull that the deadline cut: it is not", wantCode: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cons := flagdata.New(&flagdata.Config{
					Applier: discardApplier{}, StartDeadline: time.Now().Add(tt.bound),
				})

				// Handle is the pass alone, before any timer of the bound
				cons.Handle(t.Context(), &flagsource.Event{Kind: flagsource.KindPass})

				data := cons.Status()
				data.Generation = 1

				status := withData(runtimeStatus(1, 1, serving(), nil), &data)
				status.Segments.Stores = []segmentstore.ConnectionState{{Name: "cache", FirstDialPending: true}}

				src := &fakeStatus{}
				src.set(status)

				code, _ := corehttp.NewReadiness(src).Ready()
				assert.Equal(t, tt.wantCode, code)
			})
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

// holdingListener accepts connections and never answers: a store whose first dial does not end until the test ends.
func holdingListener(tb testing.TB) string {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	var (
		mu    sync.Mutex
		conns []net.Conn
		wg    sync.WaitGroup
	)

	wg.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)
			mu.Unlock()
		}
	})

	tb.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		wg.Wait()

		mu.Lock()
		defer mu.Unlock()

		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	})

	return listener.Addr().String()
}

// The relay waits for the stores that the SERVED generation uses: a store that an earlier generation bound and the
// served one dropped, with its first dial still running, does not keep /readyz at 503.
func TestReadiness_WaitsOnlyForTheStoresOfTheServedGeneration(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + holdingListener(t) + "\"], " +
			"forceSingleClient: true, timeouts: {connect: 1m}}\n",
		cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocGood)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"waiting-for-segment-stores"}`)

	// the next generation no longer has a dynamic segment on the connection
	delete(rig.flags, dynFlagsObject)

	rig.segments = nil
	rig.sets = []flagspec.FlagSet{{Name: setName, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}}

	rig.publish(t)
	rig.poll(t)

	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	// the first dial is still running: the connection is shown, not waited for
	stores := rig.core.Status().Segments.Stores
	require.Len(t, stores, 1)
	assert.Equal(t, "connecting", stores[0].State)
}

// probe asks an endpoint of the server and returns the status and the body.
func (rig *v2) probe(tb testing.TB, path string) (int, string) {
	tb.Helper()

	code, _, body := do(tb, http.MethodGet, rig.opsURL+path, "", nil)

	return code, strings.TrimSpace(string(body))
}

// tick lets the reader do one round, and waits for it to end.
func (rig *v2) tick(tb testing.TB) {
	tb.Helper()

	select {
	case rig.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(tb, "the reader is not waiting for a tick")
	}

	rig.settle(tb)
}

// awaitIncomplete waits until the flag data has taken the failure of a source into its status: the pass of the reader
// ends before the flag data handles what it sent, so a probe asked at once may still see the state before it.
func (rig *v2) awaitIncomplete(tb testing.TB) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		return len(rig.core.Status().FlagSources.Data.Incomplete) > 0
	}, waitBound, time.Millisecond, "the failure of the source is not in the status")
}

func (rig *v2) wantProbe(tb testing.TB, path string, wantCode int, wantBody string) {
	tb.Helper()

	code, body := rig.probe(tb, path)
	assert.Equal(tb, wantCode, code, path)
	assert.JSONEq(tb, wantBody, body, path)
}

func TestProbes_OutageAfterGoodLoadNeverUnready(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	require.NoError(t, os.Rename(rig.dir, rig.dir+".gone"))

	rig.tick(t)
	rig.awaitIncomplete(t)

	for range 25 {
		rig.tick(t)
		// the store is down: the relay stays ready and serves what it has, and the body says that a source is not fine
		rig.wantProbe(t, "/readyz", http.StatusOK, bodyDegraded)
		rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	}

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)
	assert.Equal(t, uint64(1), info.Config.Generation)
	assert.NotNil(t, info.Config.Staleness.LastConfirmed)
}

func TestProbes_ShutdownIsFirst(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	rig.ready.BeginShutdown()

	// the listener still answers, and the probe says why not to send traffic
	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"shutting-down"}`)
	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	rig.wantProbe(t, "/health", http.StatusOK, `{"initialized":true}`)
}

func TestProbes_CoreShutdownMakesReadyzUnready(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, rig.core.Shutdown(ctx))
	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"shutting-down"}`)
}

func TestProbes_CacheDirRestoreWithStoreDownIsReady(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "state")
	first := newV2With(t, &v2Options{cacheDir: cacheDir})
	first.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	// Shutdown writes the last snapshot before it returns
	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, first.core.Shutdown(ctx))

	if os.Geteuid() == 0 || runtime.GOOS == "windows" {
		t.Skip("a store directory that can not be read needs a user without the right to read it")
	}

	// the store is down for the second start: its directory can not be read, so every pass fails (an empty store is not a
	// store that is down: its first pass is an empty generation that replaces the restored one)
	second := newV2With(t, &v2Options{
		cacheDir: cacheDir, cold: true, down: true, dir: filepath.Join(t.TempDir(), "down"),
	})
	second.awaitGeneration(t, 1)
	second.awaitIncomplete(t)
	second.wantProbe(t, "/readyz", http.StatusOK, bodyDegraded)
	assert.Equal(t, cachestate.RestoreRestored, second.core.Status().Source.State.Restore)
	assert.Equal(t, uint64(1), second.core.Status().Source.Runtime.Generation)
}

func TestInfo_CompatAndZeroFlagSets(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.sets, rig.flags = nil, map[string][]byte{}
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	rig.wantProbe(t, "/readyz", http.StatusOK, `{"ready":true,"state":"empty"}`)

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var raw map[string]jsontext.Value
	require.NoError(t, json.Unmarshal(body, &raw, jsonkit.Lenient()))
	assert.Contains(t, raw, "cacheRefresh")
	assert.Contains(t, raw, "config")
}

// TestInfo_Degraded pins /info after a bad object and a withdrawn flag set, and that no key is in it.
func TestInfo_Degraded(t *testing.T) {
	t.Parallel()

	// a cold start: the bootstrap round ends alone before the first document. On a warm start the engine could take the
	// file and the first document in one round (it is latest-wins), and the fixture count of applied rounds would be
	// 3 or 4 depending on the scheduling.
	rig := newV2With(t, &v2Options{cold: true})
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	rig.flags["flags-bad"] = []byte(flagsYAML)
	rig.sets = []flagspec.FlagSet{
		{Name: "tenant", Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
		{Name: "shaky", Sources: []string{"flags-bad"}, APIKeys: []string{"shaky-key"}},
		{Name: "gone", Sources: []string{flagsObject}, APIKeys: []string{"gone-key"}},
	}
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	// generation 3: an object that no longer parses, and a flag set whose file was removed
	rig.flags["flags-bad"] = []byte("not: [valid")
	rig.sets = rig.sets[:2]
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, rig.gen)

	// the flag file that no longer parses keeps its last good version:
	// the flag set serves, /readyz reports degraded, and /info names the file
	rig.wantProbe(t, "/readyz", http.StatusOK, `{"ready":true,"state":"degraded"}`)

	_, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)

	for _, secret := range []string{tenantKey, "shaky-key", "gone-key", adminKey} {
		assert.NotContains(t, string(body), secret)
	}

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	// the dates come from the clocks of the stores: the fixture pins the rest, except the two counters of polling rounds
	// (see roundCounters)
	info.LatestCacheRefresh, info.Flagsets = nil, nil
	info.Config.Staleness = model.StalenessInfo{}
	roundCounters(t, info.Config.FlagSources)

	got, err := json.Marshal(info, jsonkit.Indented("  "))
	require.NoError(t, err)

	fixture.Assert(t, fixturesFS, "info_degraded.json", append(got, '\n'))
}

// TestMetricsAndInfo_AfterScriptedReloads scripts three applied rounds and one rejected, and pins every series.
func TestMetricsAndInfo_AfterScriptedReloads(t *testing.T) {
	t.Parallel()

	// a cold start: the bootstrap round ends alone before the first document. On a warm start the engine could take the
	// file and the first document in one round (it is latest-wins), and the count of applied rounds below would be
	// 2 or 3 depending on the scheduling.
	rig := newV2With(t, &v2Options{cold: true, beforeSwap: func(candidate *flagruntime.Runtime) error {
		if candidate.Generation == 3 {
			return errVeto
		}

		return nil
	}})
	// the first pass of a store without files is generation 1, empty: the bootstrap round and that one are applied
	rig.publish(t)
	rig.tick(t)
	rig.awaitGeneration(t, 2)

	// a generation moves only with content: the next one changes a flag, and the test vetoes it
	rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML)
	rig.publish(t)
	rig.tick(t)
	rig.awaitRejected(t, 3)

	now := float64(clock.Now().UnixNano()) / 1e9
	want := fmt.Sprintf(`
# HELP semaphore_config_age_seconds Seconds since the last pass over the flag set files ended.
# TYPE semaphore_config_age_seconds gauge
semaphore_config_age_seconds 0
# HELP semaphore_config_generation Config generation by layer: applied (served) and received (handed to the engine).
# TYPE semaphore_config_generation gauge
semaphore_config_generation{layer="applied"} 2
semaphore_config_generation{layer="received"} 3
# HELP semaphore_config_last_success_timestamp_seconds Unix time of the last applied round; 0 when none.
# TYPE semaphore_config_last_success_timestamp_seconds gauge
semaphore_config_last_success_timestamp_seconds %v
# HELP semaphore_config_pending_restart Settings that changed in the bootstrap file and need a restart.
# TYPE semaphore_config_pending_restart gauge
semaphore_config_pending_restart 0
# HELP semaphore_config_reload_total Reconcile rounds by result: applied, rejected, ignored.
# TYPE semaphore_config_reload_total counter
semaphore_config_reload_total{result="applied"} 3
semaphore_config_reload_total{result="ignored"} 0
semaphore_config_reload_total{result="rejected"} 1
# HELP semaphore_config_snapshot Local counter of the swaps of the runtime.
# TYPE semaphore_config_snapshot gauge
semaphore_config_snapshot 3
# HELP semaphore_resource_count Resources by kind (flagset, object, dynamicSegment, unresolvedSegment) and state.
# TYPE semaphore_resource_count gauge
semaphore_resource_count{kind="dynamicSegment",state="rejected"} 0
semaphore_resource_count{kind="dynamicSegment",state="valid"} 0
semaphore_resource_count{kind="unresolvedSegment",state="unresolved"} 0
semaphore_resource_count{kind="flagset",state="degraded"} 0
semaphore_resource_count{kind="flagset",state="pending"} 0
semaphore_resource_count{kind="flagset",state="ready"} 1
semaphore_resource_count{kind="object",state="invalid"} 0
semaphore_resource_count{kind="object",state="missing"} 0
semaphore_resource_count{kind="object",state="ok"} 2
semaphore_resource_count{kind="object",state="pending"} 0
semaphore_resource_count{kind="object",state="stale"} 0
`, now)

	require.NoError(t, testutil.GatherAndCompare(rig.metrics.Registry, strings.NewReader(want),
		"semaphore_config_age_seconds", "semaphore_config_generation",
		"semaphore_config_last_success_timestamp_seconds", "semaphore_config_pending_restart",
		"semaphore_config_reload_total", "semaphore_config_snapshot", "semaphore_resource_count",
		"semaphore_resource_status"))

	_, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)
	require.NotNil(t, info.Config.LastRejected)

	rejectedAt := clock.Now().UTC()
	assert.Equal(t, model.ReloadInfo{
		At: &rejectedAt, Outcome: "rejected", Code: flagruntime.CodeVetoed, Generation: 3,
	}, *info.Config.LastRejected)
	assert.Equal(t, map[string]uint64{"applied": 3, "rejected": 1, "ignored": 0}, info.Config.Reloads)
	assert.Equal(t, uint64(2), info.Config.Generation)
	assert.Equal(t, "rejected", info.Config.LastReload.Outcome)
	assert.Equal(t, uint64(2), info.Config.LastApplied.Generation)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
}

// A cold start finds no flag set file: the relay is up and ready with nothing to serve (every key is refused), and
// serves as soon as a flag set file appears.
func TestProbes_ColdStartThenFlagSets(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cold: true})

	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	rig.wantProbe(t, "/startupz", http.StatusOK, `{"ready":true}`)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyEmpty)
	rig.wantProbe(t, "/health", http.StatusOK, `{"initialized":true}`)

	// passes over an empty store change nothing
	rig.tick(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyEmpty)

	rig.publish(t)
	rig.poll(t)

	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
}

// A bootstrap file with no admin keys equals the empty runtime, so its round swaps nothing; the probes still answer,
// and the engine holds no snapshot.
func TestProbes_ColdStartWithoutAdminKeys(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cold: true, noAdminKeys: true})

	rig.wantProbe(t, "/startupz", http.StatusOK, `{"ready":true}`)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyEmpty)
}

// An invalid flag refuses the whole flag file it is in: nothing of the file is served, the other files of the flag set
// are, the file is told as a problem of its own, and the counters of rejected flags (which count a flag that a running
// engine refuses) stay at zero.
func TestNewConfigCollector_InvalidFlagRefusesItsFile(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	rig := newV2With(t, &v2Options{cold: true, logger: newTestLogger(logs)})

	rig.sets = []flagspec.FlagSet{
		{Name: setName, Sources: []string{flagsObject, flagsB}, APIKeys: []string{tenantKey}},
	}
	rig.flags[flagsB] = []byte(flagsWithBad)
	rig.write(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	_, err := rig.core.Refresh(ctx)
	require.NoError(t, err)

	want := fmt.Sprintf(`
%s
# TYPE semaphore_flag_rejected_total counter
semaphore_flag_rejected_total{reason="dropped"} 0
semaphore_flag_rejected_total{reason="kept"} 0
%s
# TYPE semaphore_flags_rejected gauge
semaphore_flags_rejected{reason="dropped"} 0
semaphore_flags_rejected{reason="kept"} 0
`, helpRejected, helpPresent)

	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(want), "semaphore_flag_rejected_total", "semaphore_flags_rejected",
	), "no flag reaches the engine to be rejected there")

	status := rig.core.Status().FlagSources.Data
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "flags")
	assert.Contains(t, status.Invalid[0].Reason, "not valid")

	for _, secret := range []string{tenantKey, adminKey} {
		assert.NotContains(t, logs.all(), secret)
	}
}

// Two flag set files that claim one API key at a start: the one with the smaller object key has it, the other is
// invalid,
// and /info says so: the claim, the file that has it, and no key.
func TestInfo_LostClaimIsListed(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cold: true})
	rig.sets = []flagspec.FlagSet{
		{Name: "one", Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
		{Name: "two", Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
	}
	rig.write(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	_, err := rig.core.Refresh(ctx)
	require.NoError(t, err)

	info := configInfoOf(t, rig.opsURL).Config.FlagSources
	require.NotNil(t, info)
	require.Len(t, info.Invalid, 1)
	assert.Equal(t, connName+"/flagsets/two.yaml", info.Invalid[0].File)
	assert.Contains(t, info.Invalid[0].Reason, "is claimed by "+connName+"/flagsets/one.yaml")

	raw, err := json.Marshal(info, jsonkit.Wire())
	require.NoError(t, err)
	assert.NotContains(t, string(raw), tenantKey, "an API key is never in /info")
}

// roundCounters takes the two counters of polling rounds, passes and passesSeen, out of the comparison of an /info
// fixture, and asserts what holds whatever the scheduling: the flag data handled the end of every pass (equal) and a
// pass ended (not zero). Their values depend on how many rounds the reader ran when the test asked. No other field is
// touched: the state, the sources, the counts of flag sets and flags and the generation stay exact.
func roundCounters(t *testing.T, sources *model.FlagSourceInfo) {
	t.Helper()

	require.NotNil(t, sources)
	assert.Equal(t, sources.Passes, sources.PassesSeen, "the end of every pass was handled")
	assert.Positive(t, sources.Passes)

	sources.Passes, sources.PassesSeen = 0, 0
}

// TestReadiness_StartWaiting: a connection that says startup: wait holds the readiness and the liveness until its
// check passed; without it the relay is ready and live at once.
func TestReadiness_StartWaiting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantBody  string
		wantLive  string
		wantStart string
		wantCode  int
		waiting   bool
	}{
		{
			name: "default: no wait", wantCode: http.StatusOK, wantBody: bodyServing, wantLive: `{"live":true}`,
			wantStart: bodyStarted,
		},
		{
			name: "check pending", waiting: true, wantCode: http.StatusServiceUnavailable,
			wantBody:  `{"ready":false,"reason":"waiting-for-connections"}`,
			wantLive:  `{"live":false,"reason":"waiting-for-connections"}`,
			wantStart: `{"ready":false,"reason":"waiting-for-connections"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := &fakeStatus{}
			status := runtimeStatus(2, 1, serving(), nil)
			status.StartWaiting = tt.waiting
			src.set(status)

			code, body := corehttp.NewReadiness(src).Ready()
			got, err := json.Marshal(body, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(t, tt.wantCode, code)
			assert.JSONEq(t, tt.wantBody, string(got))

			liveCode, live := corehttp.NewReadiness(src).Live()
			gotLive, err := json.Marshal(live, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(t, tt.wantCode, liveCode, "the liveness follows the wait")
			assert.JSONEq(t, tt.wantLive, string(gotLive))

			startCode, started := corehttp.NewReadiness(src).Started()
			gotStarted, err := json.Marshal(started, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(t, tt.wantCode, startCode, "the start is not complete while a gated connection is waited for")
			assert.JSONEq(t, tt.wantStart, string(gotStarted))

			status.StartWaiting = false
			src.set(status)

			startCode, _ = corehttp.NewReadiness(src).Started()
			assert.Equal(t, http.StatusOK, startCode)

			code, _ = corehttp.NewReadiness(src).Ready()
			assert.Equal(t, http.StatusOK, code)

			liveCode, _ = corehttp.NewReadiness(src).Live()
			assert.Equal(t, http.StatusOK, liveCode)
		})
	}
}

// With in-process evaluation on, the first pull is not complete for the readiness while a snapshot segment that an
// inlined flag uses waits (Segments.AwaitedSnapshots, zero when the setting is off, the start deadline passed, or the
// store failed its first dial); a flag set that is loaded after the relay was ready does not take the readiness back.
func TestReadiness_WaitsForTheSnapshotSegments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantBody string
		awaited  int
		wantCode int
		later    int
	}{
		{name: "a segment waits", awaited: 2, wantCode: http.StatusServiceUnavailable,
			wantBody: `{"ready":false,"reason":"waiting-for-snapshot-segments"}`},
		{name: "none waits", wantCode: http.StatusOK, wantBody: bodyServing},
		{name: "one waits for a flag set loaded later", wantCode: http.StatusOK, wantBody: bodyServing, later: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := &fakeStatus{}
			status := runtimeStatus(2, 1, serving(), nil)
			status.Segments.AwaitedSnapshots = tt.awaited
			src.set(status)

			ready := corehttp.NewReadiness(src)

			code, body := ready.Ready()
			got, err := json.Marshal(body, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(t, tt.wantCode, code)
			assert.JSONEq(t, tt.wantBody, string(got))

			startCode, _ := ready.Started()
			assert.Equal(t, http.StatusOK, startCode, "the start probe does not wait for the snapshot segments")

			later := runtimeStatus(2, 1, serving(), nil)
			later.Segments.AwaitedSnapshots = tt.later
			src.set(later)

			again, _ := ready.Ready()
			assert.Equal(t, http.StatusOK, again, "ready once the segments are loaded, and ready it stays")
		})
	}
}

func TestReadiness_InvalidFlagSetReportsDegraded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantBody string
		sets     map[string]*flagruntime.FlagSetStatus
		invalid  []flagdata.Problem
		count    int
		wantCode int
	}{
		{
			name:     "zero served sets with InvalidCount reports degraded instead of empty",
			sets:     map[string]*flagruntime.FlagSetStatus{},
			count:    1,
			wantCode: http.StatusOK,
			wantBody: bodyDegraded,
		},
		{
			name:     "zero served sets with Invalid slice reports degraded",
			sets:     map[string]*flagruntime.FlagSetStatus{},
			invalid:  []flagdata.Problem{{File: "src/sets/bad.yaml", Reason: "apiKeys must not contain a null entry"}},
			wantCode: http.StatusOK,
			wantBody: bodyDegraded,
		},
		{
			name:     "serving set alongside InvalidCount reports degraded",
			sets:     serving(),
			count:    25,
			wantCode: http.StatusOK,
			wantBody: bodyDegraded,
		},
		{
			name:     "no invalid files stays serving",
			sets:     serving(),
			wantCode: http.StatusOK,
			wantBody: bodyServing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status := runtimeStatus(2, 1, tt.sets, nil)
			status.FlagSources.Data.Invalid = tt.invalid
			status.FlagSources.Data.InvalidCount = tt.count

			src := &fakeStatus{}
			src.set(status)

			code, body := corehttp.NewReadiness(src).Ready()
			got, err := json.Marshal(body, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(t, tt.wantCode, code)
			assert.JSONEq(t, tt.wantBody, string(got))
		})
	}
}
