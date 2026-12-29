package relayapp_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// logStreams and logCore are steps of the shutdown in the log.
	// leftBound is how long the runtime may take to remove a goroutine whose function returned.
	leftBound  = 5 * time.Second
	logStreams = "shutdown: change streams closed"
	// logReadinessOff is the first step of the shutdown.
	logReadinessOff = "shutdown: readiness off"
	logCore         = "shutdown: core stopped"
	drainExtra      = "server:\n  shutdown: {drainDelay: 20s}\n"
	// slowBody is the body of the slow request, sent when the test says so.
	slowBody = `{"context":{"targetingKey":"u"}}`
)

// readSignalListener reports the connections that the server reads a second time: the first read took the headers,
// the second is the handler waiting for the body, so the request is in flight.
type readSignalListener struct {
	net.Listener

	reads chan string
}

type readSignalConn struct {
	net.Conn

	reads chan string
	calls atomic.Int32
}

// slowRequest is an evaluation whose body is sent in two parts.
type slowRequest struct {
	conn net.Conn
	rig  *relayRig
}

// realSignalCase is one row of TestRealSignals.
type realSignalCase struct {
	name      string
	extra     string
	wantNoLog string
	wantLog   []string
	signals   []syscall.Signal
	wantCode  int
	failStart bool
	reload    bool
}

// signalRun is a relay started by startSignalRelay.
type signalRun struct {
	ctxDone    <-chan struct{} // closed when the run context of the relay ended
	stderr     *syncBuffer
	draining   chan struct{}
	release    chan struct{}
	done       chan int
	opsAddress string
}

func (l *readSignalListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("accept: %w", err)
	}

	return &readSignalConn{Conn: conn, reads: l.reads}, nil
}

func (c *readSignalConn) Read(buf []byte) (int, error) {
	const bodyRead = 2

	if c.calls.Add(1) == bodyRead {
		c.reads <- c.Conn.RemoteAddr().String()
	}

	read, err := c.Conn.Read(buf)

	if errors.Is(err, io.EOF) {
		return read, io.EOF
	}

	if err != nil {
		return read, fmt.Errorf("read: %w", err)
	}

	return read, nil
}

// startSlowRequest sends the headers and returns once the handler of the server waits for the body.
func startSlowRequest(t *testing.T, rig *relayRig, reads <-chan string) *slowRequest {
	t.Helper()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(rig.url, "http://"))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	head := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: relay\r\nX-Api-Key: %s\r\nContent-Type: application/json\r\n"+
		"Content-Length: %d\r\n\r\n", evalPath, tenantKey, len(slowBody))
	_, err = conn.Write([]byte(head))
	require.NoError(t, err)

	want := conn.LocalAddr().String()

	deadline := time.NewTimer(waitBound)
	defer deadline.Stop()

	for {
		select {
		case got := <-reads:
			if got == want {
				return &slowRequest{conn: conn, rig: rig}
			}
		case <-deadline.C:
			require.FailNow(t, "the server did not read the request")
		}
	}
}

// finish sends the body and returns the status of the answer.
func (s *slowRequest) finish(t *testing.T) int {
	t.Helper()

	_, err := s.conn.Write([]byte(slowBody))
	require.NoError(t, err)

	resp, err := http.ReadResponse(bufio.NewReader(s.conn), nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	return resp.StatusCode
}

func (r *relayRig) awaitCode() int {
	r.store.t.Helper()

	select {
	case code := <-r.done:
		return code
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the relay did not exit", r.stderr.String())

		return 0
	}
}

// goroutinesOf counts the goroutines that carry the label of the rig.
func goroutinesOf(label string) int { return goroutinesRunning(label, "") }

// goroutinesRunning counts the goroutines that carry the label of the rig and have the function in their stack.
func goroutinesRunning(label, function string) int {
	var dump bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	count := 0

	for block := range strings.SplitSeq(dump.String(), "\n\n") {
		if strings.Contains(block, fmt.Sprintf("%q:%q", rigLabel, label)) && strings.Contains(block, function) {
			count++
		}
	}

	return count
}

// A request in flight when the signal arrives completes; the log lists the steps in order.
func TestShutdownLetsARequestInFlightFinish(t *testing.T) {
	t.Parallel()

	reads := make(chan string, 64)
	rig := startRelay(t, &rigOptions{reads: reads})
	rig.awaitGeneration(1)

	slow := startSlowRequest(t, rig, reads)

	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	assert.Equal(t, http.StatusOK, slow.finish(t), "the request in flight was served, not cut")
	assert.Equal(t, 0, rig.awaitCode())

	log := rig.stderr.String()
	last := -1

	for _, line := range []string{
		logReadinessOff, logStreams, "shutdown: API server stopped",
		logCore,
	} {
		at := strings.Index(log, line)
		require.Positive(t, at, "%q is logged", line)
		assert.Greater(t, at, last, "%q comes after the previous step", line)

		last = at
	}

	assert.NotContains(t, log, "stopped hard")
}

// A request that outlives the timeout is cut, the log says how many, and the exit code is not zero.
func TestShutdownCutsARequestThatOutlivesTheTimeout(t *testing.T) {
	t.Parallel()

	reads := make(chan string, 64)
	rig := startRelay(t, &rigOptions{reads: reads})
	rig.awaitGeneration(1)

	slow := startSlowRequest(t, rig, reads)
	_ = startSlowRequest(t, rig, reads)

	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	// the timeout ends while the request is still in flight
	(<-rig.timeoutEnd)()

	assert.Equal(t, 1, rig.awaitCode())

	_, err := slow.conn.Write([]byte(slowBody))
	if err == nil {
		var resp *http.Response

		resp, err = http.ReadResponse(bufio.NewReader(slow.conn), nil)
		if err == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = resp.Body.Close()
		}
	}

	require.Error(t, err, "the connection was cut")

	log := rig.stderr.String()
	assert.Contains(t, log, `"inFlightRequests":2`)
	assert.Contains(t, log, "shutdown: stopped hard")
}

// During the drain delay /readyz answers 503 while the API still answers 200, and the timeout starts only after it.
// The delay is kept whether or not there is a change stream to close over it.
func TestShutdownKeepsServingDuringTheDrainDelay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		streamsOff bool
		wantDelay  time.Duration
		wantCode   int
	}{
		{name: "change streams on", wantDelay: 20 * time.Second},
		{name: "change streams off", streamsOff: true, wantDelay: 20 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			delays := make(chan time.Duration, 1)
			release := make(chan struct{})
			rig := startRelay(t, &rigOptions{
				extra:      drainExtra,
				streamsOff: tt.streamsOff,
				drainWait: func(ctx context.Context, delay time.Duration) error {
					delays <- delay

					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return fmt.Errorf("test gate: %w", ctx.Err())
					}
				},
			})
			rig.awaitGeneration(1)

			t.Cleanup(func() {
				select {
				case <-release:
				default:
					close(release)
				}
			})

			rig.cancel()

			select {
			case got := <-delays:
				assert.Equal(t, tt.wantDelay, got)
			case <-rig.finished:
				require.FailNow(t, "the relay stopped without the drain delay", rig.stderr.String())
			case <-time.After(waitBound):
				require.FailNow(t, "the drain delay did not start")
			}

			status, body := doRequest(t, http.MethodGet, rig.opsURL+readyPath, "", nil)
			assert.Equal(t, http.StatusServiceUnavailable, status)
			assert.JSONEq(t, `{"ready":false,"reason":"`+reasonDown+`"}`, body)

			status, value := rig.evaluate(tenantKey)
			assert.Equal(t, http.StatusOK, status, "the API answers during the drain delay")
			assert.NotNil(t, value)

			status, body = doRequest(t, http.MethodGet, rig.opsURL+"/livez", "", nil)
			assert.Equal(t, http.StatusOK, status, "the liveness stays alive while the relay shuts down")
			assert.JSONEq(t, `{"live":true}`, body)

			assert.Empty(t, rig.timeoutFor, "the timeout of the stop has not started during the drain delay")

			close(release)

			assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())
			assert.Equal(t, tt.wantCode, rig.awaitCode())
		})
	}
}

// A request that is in flight when the shutdown starts finishes after the drain delay, not before: the drain delay does
// not cut it, and the timeout of the stop only starts when the delay is over.
func TestShutdownLetsARequestInFlightFinishAcrossTheDrainDelay(t *testing.T) {
	t.Parallel()

	delays := make(chan time.Duration, 1)
	release := make(chan struct{})
	reads := make(chan string, 64)
	rig := startRelay(t, &rigOptions{
		extra: drainExtra,
		reads: reads,
		drainWait: func(ctx context.Context, delay time.Duration) error {
			delays <- delay

			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return fmt.Errorf("test gate: %w", ctx.Err())
			}
		},
	})
	rig.awaitGeneration(1)

	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	slow := startSlowRequest(t, rig, reads)

	rig.cancel()
	assert.Equal(t, 20*time.Second, <-delays)

	// the drain delay is running: the request is still in flight, and it is served
	assert.Empty(t, rig.timeoutFor, "the timeout of the stop has not started during the drain delay")
	assert.Equal(t, http.StatusOK, slow.finish(t), "the request in flight was served during the drain delay")

	close(release)

	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())
	assert.Equal(t, 0, rig.awaitCode())
	assert.NotContains(t, rig.stderr.String(), "stopped hard")
}

// A start that failed (the port is in use) skips the drain delay: nothing serves, so there is nothing to drain.
func TestShutdownSkipsTheDrainWhenTheStartFailed(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{
		extra:       drainExtra,
		listenFails: true,
		drainWait: func(context.Context, time.Duration) error {
			assert.Fail(t, "the drain delay ran after a failed start")

			return nil
		},
	})

	assert.Equal(t, 1, rig.awaitCode())
	assert.Contains(t, rig.stderr.String(), errPortInUse.Error())
	assert.NotContains(t, rig.stderr.String(), "still serving")
}

// While the start of the server is held (a slow initialisation that ignores its context), the shutdown still ends
// at its timeout: the core is stopped, the exit code is not zero, and the held start is joined once it is released.
func TestShutdownIsBoundedWhileTheStartIsHeld(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{})
	gate := make(chan struct{})
	rig := startRelay(t, &rigOptions{serverOptions: []api.Option{api.WithStartupStep(func(context.Context) {
		close(entered)
		<-gate
	})}})

	// registered after the rig: it runs first, so the held start returns and the rig can join it
	t.Cleanup(func() { close(gate) })

	select {
	case <-entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the start of the server did not reach its startup step")
	}

	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())
	(<-rig.timeoutEnd)()
	// the rest of the shutdown has its own context, from what was left when the servers stopped: ended too
	(<-rig.timeoutEnd)()

	assert.Equal(t, 1, rig.awaitCode())

	log := rig.stderr.String()
	assert.Contains(t, log, "shutdown: core", "the core was stopped although the server was held")
	assert.Contains(t, log, "shutdown: stopped hard")
}

// The shutdown context ended during the drain delay (the second signal): the drain ends at once, the relay stops
// hard.
func TestShutdownSecondSignalStopsHard(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{})
	rig := startRelay(t, &rigOptions{
		extra: drainExtra,
		drainWait: func(ctx context.Context, _ time.Duration) error {
			close(entered)
			<-ctx.Done()

			return fmt.Errorf("test gate: %w", ctx.Err())
		},
	})
	rig.awaitGeneration(1)
	rig.cancel()

	select {
	case <-entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the drain delay did not start")
	}

	(<-rig.hardStop)()

	assert.Equal(t, 1, rig.awaitCode())

	log := rig.stderr.String()
	assert.Contains(t, log, "shutdown: the drain delay was cut short")
	assert.Contains(t, log, "shutdown: stopped hard")
}

// A second stop request that finds nothing left to cut is a hard stop all the same: the exit code is not zero.
func TestShutdownSecondSignalWithNothingToCutExitsOne(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{})
	rig := startRelay(t, &rigOptions{
		extra:             drainExtra,
		stagesOutliveStop: true,
		drainWait: func(ctx context.Context, _ time.Duration) error {
			close(entered)
			<-ctx.Done()

			return nil
		},
	})
	rig.awaitGeneration(1)
	rig.cancel()
	awaitClosed(t, entered, "the drain delay did not start", rig)

	(<-rig.hardStop)()

	assert.Equal(t, 1, rig.awaitCode())
	assert.Contains(t, rig.stderr.String(), "shutdown: stopped hard")
}

// The shutdown context ended while a request is in flight (the second signal): the relay stops hard, the log says
// what was cut, and the exit code is not zero.
func TestShutdownContextEndedDuringTheHTTPDrain(t *testing.T) {
	t.Parallel()

	reads := make(chan string, 64)
	rig := startRelay(t, &rigOptions{reads: reads})
	rig.awaitGeneration(1)

	slow := startSlowRequest(t, rig, reads)

	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	(<-rig.hardStop)()

	assert.Equal(t, 1, rig.awaitCode())
	assert.Contains(t, rig.stderr.String(), `"inFlightRequests":1`)

	_, err := slow.conn.Write([]byte(slowBody))
	if err == nil {
		resp, readErr := http.ReadResponse(bufio.NewReader(slow.conn), nil)
		if readErr == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = resp.Body.Close()
		}

		err = readErr
	}

	require.Error(t, err, "the connection was cut")
}

// The run context ends while a reload is held on a gate: the watcher of the second stop request is already there,
// so the shutdown context ends, the shutdown skips the drain delay, stops hard and exits 1.
func TestSecondStopRequestIsNotLostDuringAReload(t *testing.T) {
	t.Parallel()

	var reloading atomic.Bool

	entered := make(chan struct{})
	gate := make(chan struct{})

	rig := startRelay(t, &rigOptions{
		extra: drainExtra,
		readFile: func(name string) ([]byte, error) {
			if reloading.Load() {
				close(entered)
				<-gate
			}

			return os.ReadFile(name)
		},
		drainWait: func(context.Context, time.Duration) error {
			assert.Fail(t, "the drain delay ran after a hard stop")

			return nil
		},
		// the shutdown ends its first step only once the hard stop reached its context
		onDraining: func(ctx context.Context) {
			select {
			case <-ctx.Done():
			case <-time.After(waitBound):
				assert.Fail(t, "the shutdown context did not end")
			}
		},
	})
	rig.awaitGeneration(1)

	// registered after the rig: it runs first, so the held reload ends before the rig is joined
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	reloading.Store(true)

	rig.reload <- struct{}{}

	select {
	case <-entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the reload did not start")
	}

	rig.cancel() // the first stop request, while the loop is busy

	select {
	case endShutdown := <-rig.hardStop: // the watcher of the second one exists already
		endShutdown()
	case <-time.After(waitBound):
		require.FailNow(t, "no watcher of the second stop request while the reload was held")
	}

	close(gate)

	assert.Equal(t, 1, rig.awaitCode())
	assert.Contains(t, rig.stderr.String(), "shutdown: stopped hard")
	assert.NotContains(t, rig.stderr.String(), "still serving")
}

// A failure after the start begins the shutdown: the first stop request after it (a signal) is the operator's stop
// and cleanup goes on, it is not a hard stop. The exit code is the failure's, and nothing is cut.
func TestFirstStopRequestAfterAFailureIsNotAHardStop(t *testing.T) {
	t.Parallel()

	inCleanup := make(chan struct{})
	release := make(chan struct{})

	rig := startRelay(t, &rigOptions{
		listenFails: true,
		onDraining: func(context.Context) {
			close(inCleanup)
			<-release
		},
	})

	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	select {
	case <-inCleanup:
	case <-time.After(waitBound):
		require.FailNow(t, "the cleanup after the failure did not start")
	}

	rig.cancel() // the first signal, during the cleanup

	select {
	case <-rig.hardStop: // the watcher of the next request exists; nobody ends the shutdown context
	case <-time.After(waitBound):
		require.FailNow(t, "no watcher of the next stop request after the first signal")
	}

	close(release)

	assert.Equal(t, 1, rig.awaitCode(), "the exit code is the failure's")
	assert.Contains(t, rig.stderr.String(), logCore, "the cleanup completed")
	assert.NotContains(t, rig.stderr.String(), "stopped hard")
}

// The context given to the shutdown is not the signal context: it is alive when the signal context is done.
func TestShutdownContextIsNotTheSignalContext(t *testing.T) {
	t.Parallel()

	type seen struct {
		shutdownErr, signalErr error
	}

	got := make(chan seen, 1)

	var rig *relayRig

	rig = startRelay(t, &rigOptions{onDraining: func(ctx context.Context) {
		got <- seen{shutdownErr: ctx.Err(), signalErr: rig.signalErr()}
	}})
	rig.awaitGeneration(1)
	rig.cancel()

	assert.Equal(t, 0, rig.awaitCode())

	select {
	case s := <-got:
		require.ErrorIs(t, s.signalErr, context.Canceled, "the signal context is done")
		require.NoError(t, s.shutdownErr, "the shutdown context is not cancelled by it")
	default:
		require.FailNow(t, "the shutdown hook did not run")
	}
}

// Every goroutine of the relay is joined when run returns.
func TestShutdownJoinsEveryGoroutine(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)
	assert.Positive(t, goroutinesOf(rig.label), "the relay runs goroutines under the label")

	// the workers of the two streams (websocket and SSE) keep the label that started them: wait until both entered
	// their run loops, then count
	require.Eventually(t, func() bool { return goroutinesRunning(rig.label, "(*lane).run") == 2 },
		waitBound, time.Millisecond, "the stream workers did not enter their run loops")

	assert.Equal(t, 2, goroutinesRunning(rig.label, "(*lane).run"), "the stream workers carry the label")

	rig.cancel()
	assert.Equal(t, 0, rig.awaitCode())

	<-rig.finished

	// Shutdown joined everything it owns: the stream workers and the heartbeats (joined in Close, and the done
	// channels of the lanes), the loops and the watchers. That is what the join signals show. This
	// wait covers only the runtime's own teardown: a goroutine whose function returned (it signalled its end) can
	// still be listed for an instant, and nothing in Go joins that last step. It is bounded, and a goroutine that
	// is really left fails the test with its stack.
	left := ""

	ended := assert.Eventually(t, func() bool {
		left = labelled(rig.label)

		return left == ""
	}, leftBound, time.Millisecond, "goroutines of the relay are left")
	if !ended {
		assert.Fail(t, "goroutines of the relay are left", left)
	}
}

// labelled lists the stacks of the goroutines that carry the label of the rig.
func labelled(label string) string {
	var dump bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	var out strings.Builder

	for block := range strings.SplitSeq(dump.String(), "\n\n") {
		// the loop of os/signal is the runtime's, started by the first Notify of the process: it takes the labels of
		// the goroutine that called it, whichever test that was, and it never ends
		if strings.Contains(block, fmt.Sprintf("%q:%q", rigLabel, label)) &&
			!strings.Contains(block, "os/signal.loop") {
			_, _ = out.WriteString(block + "\n\n")
		}
	}

	return out.String()
}

// The shutdown settings of the file: the timeout that bounds the stop after the drain delay, and the drain delay
// itself (unset is none, a short delay passes on the timer of the process).
func TestRun_ShutdownSettingsOfTheFile(t *testing.T) {
	t.Parallel()

	type wantResult struct {
		timeout  time.Duration
		code     int
		draining bool
	}

	tests := []struct {
		name  string
		extra string
		want  wantResult
	}{
		{
			name:  "a timeout",
			extra: "server:\n  shutdown: {timeout: 1m}\n",
			want:  wantResult{timeout: time.Minute, code: 0, draining: false},
		},
		{
			name:  "a short drain delay passes",
			extra: "server:\n  shutdown: {drainDelay: 1ms}\n",
			want:  wantResult{timeout: bootstrap.DefaultShutdownTimeout, code: 0, draining: true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{extra: tt.extra})
			rig.awaitGeneration(1)
			rig.cancel()

			got := wantResult{
				timeout:  rig.awaitTimeout(),
				code:     rig.awaitCode(),
				draining: strings.Contains(rig.stderr.String(), "shutdown: draining, still serving"),
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

// Real signals, as the contexts of main.go see them. A signal reaches every context of the process that watches
// it, so the rows run one after the other and are not parallel. The listener is open from the start: no port is
// chosen and released.
//
//nolint:paralleltest // a real signal reaches every watching context of the process: the rows must not overlap
func TestRealSignals(t *testing.T) {
	for _, tt := range realSignalCases() {
		t.Run(tt.name, func(t *testing.T) {
			run := startSignalRelay(t, &tt)
			run.awaitRunning(t, &tt)

			if tt.reload {
				requestReload(t, run.opsAddress, run.stderr)
			}

			run.deliver(t, &tt)

			awaitExit(t, run.done, tt.wantCode, run.stderr)

			assertSteps(t, run.stderr.String(), tt.wantLog)

			if tt.wantNoLog != "" {
				assert.NotContains(t, run.stderr.String(), tt.wantNoLog)
			}
		})
	}
}

func realSignalCases() []realSignalCase {
	return []realSignalCase{
		{
			// SIGHUP asks for a reload of the file: it is queued and the relay keeps serving until the stop request
			name: "SIGHUP reloads and the relay keeps serving", reload: true,
			signals: []syscall.Signal{syscall.SIGTERM},
			wantLog: []string{"reload queued", logReadinessOff, logCore},
		},
		{
			name: "SIGTERM stops the relay in order", signals: []syscall.Signal{syscall.SIGTERM},
			wantLog: []string{
				logReadinessOff, logStreams, "shutdown: API server stopped",
				logCore,
			},
			wantNoLog: "stopped hard",
		},
		{
			name: "a second SIGINT during the drain delay stops hard", extra: drainExtra,
			signals:  []syscall.Signal{syscall.SIGTERM, syscall.SIGINT},
			wantCode: 1,
			wantLog:  []string{"shutdown: stopped hard"}, // the signal may come before or during the drain delay
		},
		{
			// the first signal after a failure is the operator's stop request: cleanup goes on, nothing is cut
			name: "one SIGTERM after a failed start is not a hard stop", failStart: true, extra: drainExtra,
			signals: []syscall.Signal{syscall.SIGTERM}, wantCode: 1,
			wantLog:   []string{logStreams, logCore},
			wantNoLog: "stopped hard",
		},
	}
}

// startSignalRelay runs the relay of the row in a goroutine, on listeners that are open from the start.
func startSignalRelay(t *testing.T, tt *realSignalCase) *signalRun {
	t.Helper()

	// a stop signal that arrives after the relay stopped watching must fail the row, not end the test binary: the
	// test watches both until its end. Registered first, so it is released last.
	late := make(chan os.Signal, 1)
	signal.Notify(late, os.Interrupt, syscall.SIGTERM)
	t.Cleanup(func() { signal.Stop(late) })

	dir := t.TempDir()
	(&store{t: t, dir: dir}).publish(1)

	cfg := filepath.Join(t.TempDir(), "bootstrap.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte(bootstrapDoc(dir, tt.extra)), 0o600))

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = listener.Close() }) // already closed by the relay when the test passes

	// the probes are served by the ops listener, which a failed start does not reach
	opsListener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = opsListener.Close() })

	opsAddress := opsListener.Addr().String()
	args := []string{"--config", cfg}

	if !tt.failStart {
		args = append(args, "--ops-listen="+opsAddress)
	}

	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	t.Cleanup(stop)

	run := &signalRun{
		ctxDone: ctx.Done(), stderr: &syncBuffer{}, opsAddress: opsAddress,
		draining: make(chan struct{}), release: make(chan struct{}), done: make(chan int, 1),
	}

	go func() {
		run.done <- relayapp.Main(ctx, args, &syncBuffer{}, run.stderr, noEnv,
			relayapp.Build{Version: testVersion},
			func(opts *relayapp.Options) {
				opts.ServerOptions = []api.Option{api.WithListener(listener), api.WithMonitoringListener(opsListener)}
				if tt.failStart {
					opts.ServerOptions = []api.Option{
						api.WithListenFunc(func(context.Context, string, string) (net.Listener, error) {
							return nil, errPortInUse
						}),
					}
				}

				// the drain delay of the real timer is long: only the second signal ends it
				opts.OnDraining = func(context.Context) {
					close(run.draining)

					if tt.failStart {
						<-run.release // the cleanup after the failure is held until the signal arrived
					}
				}
			})
	}()

	return run
}

// awaitRunning waits until the relay serves, or, for a failed start, until the held cleanup began.
func (r *signalRun) awaitRunning(t *testing.T, tt *realSignalCase) {
	t.Helper()

	if !tt.failStart {
		require.Eventually(t, func() bool { return ready(t, r.opsAddress) }, waitBound,
			20*time.Millisecond, "the relay never became ready")

		return
	}

	// registered before the wait: the held hook is released whatever happens next
	t.Cleanup(func() {
		select {
		case <-r.release:
		default:
			close(r.release)
		}
	})

	awaitSignal(t, r.draining, "the cleanup after the failure did not start", r.stderr)
}

// deliver sends the signals of the row, the second one when the shutdown has begun.
func (r *signalRun) deliver(t *testing.T, tt *realSignalCase) {
	t.Helper()

	deliverSignal(t, tt.signals[0])

	if tt.failStart {
		// the run context ended: the signal was seen by the first watcher only
		select {
		case <-r.ctxDone:
		case <-time.After(waitBound):
			require.FailNow(t, "the run context did not end on the signal", r.stderr.String())
		}

		close(r.release)
	}

	if len(tt.signals) > 1 {
		// the shutdown context watches signals before the hook runs
		awaitSignal(t, r.draining, "the shutdown did not start", r.stderr)

		deliverSignal(t, tt.signals[1])
	}
}

// ready tells whether /readyz of the address answers 200.
func ready(tb testing.TB, address string) bool {
	tb.Helper()

	req, err := http.NewRequestWithContext(tb.Context(), http.MethodGet, "http://"+address+readyPath, http.NoBody)
	if err != nil {
		return false
	}

	resp, err := testclient.New(tb).Do(req)
	if err != nil {
		return false
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	return resp.StatusCode == http.StatusOK
}

// awaitSignal waits for the channel, within the failure bound.
func awaitSignal(t *testing.T, signalled <-chan struct{}, failure string, stderr *syncBuffer) {
	t.Helper()

	select {
	case <-signalled:
	case <-time.After(waitBound):
		require.FailNow(t, failure, stderr.String())
	}
}

// assertSteps checks that every step is in the log, in the order given.
func assertSteps(t *testing.T, log string, steps []string) {
	t.Helper()

	last := -1

	for _, step := range steps {
		at := strings.Index(log, step)
		require.Positive(t, at, "%q is logged", step)
		assert.Greater(t, at, last, "%q follows the previous step", step)

		last = at
	}
}

// requestReload sends SIGHUP and waits until the relay says that it queued the reload; it keeps serving.
func requestReload(t *testing.T, address string, stderr *syncBuffer) {
	t.Helper()

	deliverSignal(t, syscall.SIGHUP)
	require.Eventually(t, func() bool { return strings.Contains(stderr.String(), "reload queued") },
		waitBound, time.Millisecond, "the reload was not queued")
	assert.True(t, ready(t, address), "the relay keeps serving after the reload")
}

// awaitExit waits for the exit code of the relay.
func awaitExit(t *testing.T, done <-chan int, want int, stderr *syncBuffer) {
	t.Helper()

	select {
	case code := <-done:
		assert.Equal(t, want, code)
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not exit", stderr.String())
	}
}
