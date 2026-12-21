package relayapp_test

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// exportBackend is the destination of an exporter: it counts the events it was sent, and it answers when the test
// lets it (gate) or never (hang), a request that its client gave up ends.
type exportBackend struct {
	server *httptest.Server
	// arrived is closed by the first request, abandoned when a request ended because its client went away.
	arrived    chan struct{}
	abandoned  chan struct{}
	gate       chan struct{}
	events     atomic.Int64
	failStatus int
	hang       bool
}

// newExportBackend starts a backend. With hang it never answers; with a gate it answers once the gate is closed; else
// it answers at once.
func newExportBackend(tb testing.TB, hang bool, gate chan struct{}) *exportBackend {
	tb.Helper()

	return newExportBackendWithStatus(tb, hang, gate, 0)
}

// newFailingExportBackend starts a backend that answers every request at once with failStatus.
func newFailingExportBackend(tb testing.TB, failStatus int) *exportBackend {
	tb.Helper()

	return newExportBackendWithStatus(tb, false, nil, failStatus)
}

func newExportBackendWithStatus(tb testing.TB, hang bool, gate chan struct{}, failStatus int) *exportBackend {
	tb.Helper()

	backend := &exportBackend{
		arrived:    make(chan struct{}),
		abandoned:  make(chan struct{}),
		gate:       gate,
		failStatus: failStatus,
		hang:       hang,
	}

	var arrived, abandoned sync.Once

	backend.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// the whole body is read, so that the server notices a client that went away
		//nolint:errcheck // best-effort parse; mismatch fails next assertion
		body, _ := io.ReadAll(r.Body)

		arrived.Do(func() { close(backend.arrived) })

		if backend.failStatus != 0 {
			w.WriteHeader(backend.failStatus)

			return
		}

		if backend.hang || backend.gate != nil {
			var open <-chan struct{}
			if backend.gate != nil {
				open = backend.gate
			}

			select {
			case <-open:
			case <-r.Context().Done():
				abandoned.Do(func() { close(backend.abandoned) })

				return
			}
		}

		var payload struct {
			Events []any `json:"events"`
		}

		//nolint:errcheck // best-effort parse; mismatch fails next assertion
		_ = json.Unmarshal(body, &payload, jsonkit.Lenient())

		backend.events.Add(int64(len(payload.Events)))
		w.WriteHeader(http.StatusOK)
	}))

	tb.Cleanup(func() {
		// a client that gave up is not waited for: the connections are closed first
		backend.server.CloseClientConnections()
		backend.server.Close()
	})

	return backend
}

// exporterRig starts a relay with one webhook exporter on the backend; the window of the exporter drain is the one of
// the test.
func exporterRig(tb testing.TB, backend *exportBackend, extra string, ropts *rigOptions) *relayRig {
	tb.Helper()

	return exporterRigWith(tb, backend, "exporters:\n  slow: {kind: webhook, endpointUrl: {fromEnv: BACKEND_URL}}\n",
		extra, ropts)
}

func exporterRigWith(
	tb testing.TB, backend *exportBackend, exporterBlock, extra string, ropts *rigOptions,
) *relayRig {
	tb.Helper()

	ropts.exporterWindow = true
	ropts.extra = exporterBlock + extra
	ropts.lookupEnv = func(name string) (string, bool) {
		if name == "BACKEND_URL" {
			return backend.server.URL, true
		}

		return "", false
	}

	t, ok := tb.(*testing.T)
	require.True(tb, ok)

	rig := startRelay(t, ropts)
	rig.awaitGeneration(1)

	return rig
}

func (r *relayRig) awaitWindow() {
	r.store.t.Helper()

	select {
	case <-r.windowFor:
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the relay did not open the window of the exporter drain", r.stderr.String())
	}
}

func awaitClosed(tb testing.TB, ch <-chan struct{}, what string, rig *relayRig) {
	tb.Helper()

	select {
	case <-ch:
	case <-time.After(waitBound):
		require.FailNow(tb, what, rig.stderr.String())
	}
}

func assertNoLeft(t *testing.T, rig *relayRig) {
	t.Helper()

	<-rig.finished

	left := ""

	ended := assert.Eventually(t, func() bool {
		left = labelled(rig.label)

		return left == ""
	}, leftBound, time.Millisecond, "goroutines of the relay are left")
	if !ended {
		assert.Fail(t, "goroutines of the relay are left", left)
	}
}

// The event of a request that finishes during the drain delay is exported before the relay exits: the exporters drain
// after the servers stopped, so it is in.
func TestShutdownExportsTheEventOfARequestThatFinishesDuringTheDrain(t *testing.T) {
	t.Parallel()

	backend := newExportBackend(t, false, nil)
	reads := make(chan string, 64)
	release := make(chan struct{})
	rig := exporterRig(t, backend, drainExtra, &rigOptions{
		reads: reads,
		drainWait: func(ctx context.Context, _ time.Duration) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})

	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	slow := startSlowRequest(t, rig, reads)

	rig.cancel()
	assert.Zero(t, backend.events.Load(), "nothing is exported while the relay drains")
	assert.Equal(t, http.StatusOK, slow.finish(t), "the request finishes during the drain delay")

	close(release)
	rig.awaitTimeout()
	rig.awaitWindow()

	assert.Equal(t, 0, rig.awaitCode())
	assert.Equal(t, int64(1), backend.events.Load(), "the event of the request was exported before the exit")
	assert.Contains(t, rig.stderr.String(), "shutdown: exporters drained")
	assert.NotContains(t, rig.stderr.String(), "stopped hard")
}

// A request that never finishes uses the whole timeout of the servers and is cut; the exporter still has its window,
// and a healthy exporter sends everything: nothing is dropped.
func TestShutdownGivesTheExportersTheirWindowWhenTheServersUsedTheTimeout(t *testing.T) {
	t.Parallel()

	backend := newExportBackend(t, false, nil)
	reads := make(chan string, 64)
	rig := exporterRig(t, backend, "", &rigOptions{reads: reads})

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	_ = startSlowRequest(t, rig, reads) // never finishes

	rig.cancel()
	rig.awaitTimeout()

	// the timeout of the servers is spent: the request is cut
	(<-rig.timeoutEnd)()

	rig.awaitWindow()

	assert.Equal(t, 1, rig.awaitCode(), "a request was cut")
	assert.Equal(t, int64(1), backend.events.Load(), "the exporter still had its window: no event was dropped")

	log := rig.stderr.String()
	assert.Contains(t, log, "shutdown: exporters drained")
	assert.NotContains(t, log, "shutdown finished with undelivered events")
}

// A healthy exporter that needs time is not cut while its window is open: the call is answered when the test says so.
func TestShutdownDoesNotCutAnExporterWhileItsWindowIsOpen(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	backend := newExportBackend(t, false, gate)
	rig := exporterRig(t, backend, "", &rigOptions{})

	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	rig.cancel()
	rig.awaitTimeout()
	rig.awaitWindow()
	awaitClosed(t, backend.arrived, "the exporter did not reach its backend", rig)

	select {
	case code := <-rig.done:
		require.FailNow(t, "the relay exited while the exporter was still sending", "code %d", code)
	default:
	}

	close(gate)

	assert.Equal(t, 0, rig.awaitCode())
	assert.Equal(t, int64(1), backend.events.Load())
	assert.Contains(t, rig.stderr.String(), "shutdown: exporters drained")
	assert.NotContains(t, rig.stderr.String(), "shutdown finished with undelivered events")
}

// An exporter that does not answer is cut at the end of its window: the call is cancelled, the log counts the events
// that were not confirmed delivered in one warning, the exit code is 0, and no goroutine is left.
func TestShutdownCutsAHungExporterAtTheEndOfItsWindow(t *testing.T) {
	t.Parallel()

	backend := newExportBackend(t, true, nil)
	rig := exporterRig(t, backend, "", &rigOptions{})

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	rig.cancel()
	rig.awaitTimeout()
	rig.awaitWindow()

	// the flush of the final drain is in flight
	awaitClosed(t, backend.arrived, "the exporter did not reach its backend", rig)

	(<-rig.windowEnd)()

	assert.Equal(t, 0, rig.awaitCode(), "a cut exporter is a warning, not a failed shutdown")
	awaitClosed(t, backend.abandoned, "the request to the backend was not cancelled", rig)

	// the instance goroutine logs after the shutdown returned: the log is read once every goroutine of the relay ended
	assertNoLeft(t, rig)

	log := rig.stderr.String()
	assert.Contains(t, log, "the exporter was abandoned at the end of its drain window")
	assert.Contains(t, log, `"pending":1`)
	assert.Equal(t, 1, strings.Count(log, "shutdown finished with undelivered events"), "one warning")
	assert.Contains(t, log, `"exportersCut":1`)
	assert.Contains(t, log, `"notConfirmedDelivered":1`)
	assert.NotContains(t, log, "shutdown: exporters drained")
	assert.Zero(t, backend.events.Load())
}

// An exporter that fails at once and keeps its batch finishes inside its drain window without being cut: shutdown
// exits 0 and logs a warning naming the count of undelivered events, with exportersCut at 0.
func TestShutdownWarnsWhenAnExporterFailsAtOnce(t *testing.T) {
	t.Parallel()

	backend := newFailingExportBackend(t, http.StatusInternalServerError)
	cfg := "exporters:\n  slow:\n    kind: webhook\n" +
		"    endpointUrl: {fromEnv: BACKEND_URL}\n" +
		"    retry: {maxAttempts: 1, onExhausted: keep}\n"
	rig := exporterRigWith(t, backend, cfg, "", &rigOptions{})

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	rig.cancel()
	rig.awaitTimeout()
	rig.awaitWindow()
	awaitClosed(t, backend.arrived, "the exporter did not reach its backend", rig)

	assert.Equal(t, 0, rig.awaitCode(), "undelivered events warn without failing shutdown")
	assertNoLeft(t, rig)

	log := rig.stderr.String()
	assert.Contains(t, log, "the exporter was abandoned at the end of its drain window")
	assert.Contains(t, log, `"pending":1`)
	assert.Contains(t, log, `"deadlinePassed":false`)
	assert.Equal(t, 1, strings.Count(log, "shutdown finished with undelivered events"), "one warning")
	assert.Contains(t, log, `"exportersCut":0`)
	assert.Contains(t, log, `"notConfirmedDelivered":1`)
	assert.NotContains(t, log, "shutdown: exporters drained")
	assert.Zero(t, backend.events.Load())
}

// The second signal during the window of the exporters stops everything at once.
func TestShutdownSecondSignalEndsTheExporterWindow(t *testing.T) {
	t.Parallel()

	backend := newExportBackend(t, true, nil)
	rig := exporterRig(t, backend, "", &rigOptions{})

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	rig.cancel()
	rig.awaitTimeout()
	rig.awaitWindow()
	awaitClosed(t, backend.arrived, "the exporter did not reach its backend", rig)

	// the window is not ended: only the second signal is
	(<-rig.hardStop)()

	assert.Equal(t, 1, rig.awaitCode())
	awaitClosed(t, backend.abandoned, "the request to the backend was not cancelled", rig)
	assertNoLeft(t, rig)
}

// The window of the exporters takes nothing from the timeout: the timeout ran out while a healthy exporter used its
// window (the test ends the context of the servers then), and the loops, the notifiers and the stores still stop
// within what was left when the servers stopped. The exit status is 0 and nothing is logged as cut.
func TestShutdownTheExporterWindowDoesNotEatTheTimeoutOfTheRest(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	backend := newExportBackend(t, false, gate)
	rig := exporterRig(t, backend, "", &rigOptions{})

	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	rig.cancel()
	rig.awaitTimeout()
	rig.awaitWindow()
	awaitClosed(t, backend.arrived, "the exporter did not reach its backend", rig)

	// the exporter is using its window: the clock of the timeout would have run out by now
	(<-rig.timeoutEnd)()

	close(gate)

	assert.Equal(t, 0, rig.awaitCode(), "the rest of the shutdown had its time")
	assert.Equal(t, int64(1), backend.events.Load())

	log := rig.stderr.String()
	assert.NotContains(t, log, "stopped hard")
	assert.NotContains(t, log, "did not stop")
	assert.Contains(t, log, "shutdown: core stopped")
}

// The second signal during the last stage ends it at once: a loop that does not stop does not hold the exit.
func TestShutdownSecondSignalEndsTheLastStage(t *testing.T) {
	t.Parallel()

	hold := make(chan struct{})
	entered := make(chan struct{}, 1)
	rig := startRelay(t, &rigOptions{onCoreStop: func() {
		select {
		case entered <- struct{}{}:
		default:
		}

		<-hold
	}})
	rig.awaitGeneration(1)

	// registered after the rig: it runs first, so that the held loop returns and the rig can join it
	t.Cleanup(func() { close(hold) })

	rig.cancel()
	rig.awaitTimeout()
	awaitClosed(t, entered, "the core did not start to stop", rig)

	(<-rig.hardStop)()

	assert.Equal(t, 1, rig.awaitCode())
}
