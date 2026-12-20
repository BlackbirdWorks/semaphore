package relaycore_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// userID is the member of the segment.
const userID = "user"

// modeWait is the startup setting that holds the start.
const modeWait = "wait"

// startupKind is a kind of segment store (the type redis) whose first dials are refused: the store accepts from the
// dial after failFirst failures (a negative number: never).
type startupKind struct {
	source    *segmenttest.MemorySource
	dials     *atomic.Int32
	connected chan struct{}
	once      *sync.Once
	// failClass is the class of the failed dials: refused when empty.
	failClass connectcheck.Class
	failFirst int32
}

type startupHandle struct{ source *segmenttest.MemorySource }

// initProvider is a lookup provider that has an Init, like the real stores: its first run proves the store.
type initProvider struct{ *segmenttest.MemorySource }

type initOK struct{}

type readyAnswer struct {
	reason string
	code   int
	// liveCode is the answer of /livez: it follows the wait of a gated connection.
	liveCode int
	// startCode is the answer of /startupz: it follows the wait of a gated connection too.
	startCode int
}

type startupWant struct {
	value  any
	before readyAnswer
	after  readyAnswer
}

func (startupKind) Type() string { return bootstrap.TypeRedis }

func (startupKind) Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{Provider: lookupCaps{}, Source: snapshotCaps{}, Versioner: snapshotCaps{}}
}

func (k startupKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{Endpoint: "127.0.0.1:1", Dial: func(context.Context) (segmentstore.Handle, error) {
		n := k.dials.Add(1)
		if k.failFirst < 0 || n <= k.failFirst {
			if k.failClass != "" {
				return nil, connectcheck.Fail(k.failClass)
			}

			return nil, connectcheck.Fail(connectcheck.ClassRefused)
		}

		k.once.Do(func() { close(k.connected) })

		return startupHandle{source: k.source}, nil
	}}
}

func (h startupHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: initProvider{h.source}, Versioner: h.source, Source: h.source}, nil
}

func (startupHandle) Close() error { return nil }

func (p initProvider) Capabilities() segment.Capabilities {
	caps := p.MemorySource.Capabilities()
	caps.Initializer = initOK{}

	return caps
}

func (initOK) Init(context.Context) error { return nil }

// A connection that says startup: wait holds the readiness and the liveness (reason waiting-for-connections) until its
// store answered: the relay is ready and live then, with the real membership at the first evaluation; when no check
// passes inside startTimeout the run ends with ErrStartFailed and the probes never answer 200; a gated connection that
// no segment uses is dialled at once.
func TestStartup_GatedConnection(t *testing.T) {
	t.Parallel()

	waiting := readyAnswer{
		code: http.StatusServiceUnavailable, reason: corehttp.ReasonWaitingForConnections,
		liveCode: http.StatusServiceUnavailable, startCode: http.StatusServiceUnavailable,
	}
	ready := readyAnswer{code: http.StatusOK, liveCode: http.StatusOK, startCode: http.StatusOK}

	tests := map[string]struct {
		mode      string
		failClass connectcheck.Class
		want      startupWant
		failFirst int32
		segments  bool
		never     bool
		skipped   bool
		// line is a row whose store never answers and that is not gated: the check still logs its failure.
		line bool
	}{
		"wait, store accepts after three dials, first evaluation is a member": {
			mode: modeWait, failFirst: 3, segments: true, want: startupWant{before: waiting, after: ready, value: 1},
		},
		"wait, store resets three dials, then accepts: the start succeeds": {
			mode: modeWait, failFirst: 3, failClass: connectcheck.ClassOther, segments: true,
			want: startupWant{before: waiting, after: ready, value: 1},
		},
		"wait, store refuses the password: the start fails": {
			mode: modeWait, failFirst: -1, failClass: connectcheck.ClassAuth, segments: true, never: true,
		},
		"wait, nothing binds the connection, store reachable: ready at once": {
			mode: modeWait, want: startupWant{before: ready, after: ready, value: 1},
		},
		"skip, store never answers: ready, nothing held": {
			mode: "skip", failFirst: -1, want: startupWant{before: ready, after: ready, value: 1}, skipped: true,
		},
		"wait, store never answers: the start fails": {mode: modeWait, failFirst: -1, segments: true, never: true},
		"wait, no segment binds the connection, store never answers: the start fails": {
			mode: modeWait, failFirst: -1, never: true,
		},
		"skip, segment bound, store never answers: the check line is still logged": {
			mode: "skip", failFirst: -1, segments: true, line: true,
		},
		"absent, segment bound, store never answers: the check line is still logged": {
			mode: "", failFirst: -1, segments: true, line: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				opts := secretOptions(nil)
				dir := t.TempDir()
				put := filePut(t, dir)

				targeting, setSegments := "", ""
				if tt.segments {
					targeting = "  targeting:\n    - {name: m, query: 'targetingKey in segment(\"" + segBeta +
						"\")', variation: on}\n"
					setSegments = "segments:\n  - {key: segments/s.yaml}\n"
				}

				put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
					"  - {name: "+segBeta+", connection: store, mode: lookup}\n"))

				defaultVar := "off"
				if !tt.segments {
					defaultVar = "on"
				}

				put("flags/a.yaml", []byte(flagName+":\n  variations: {on: 1, off: 0}\n"+targeting+
					"  defaultRule: {variation: "+defaultVar+"}\n"))
				put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
					setSegments))

				deps, harness := newBubbleDeps(t, opts)
				deps.NoConnectionChecks = false

				logs := &syncBuffer{}
				deps.Logger = slog.New(slog.NewJSONHandler(logs, nil))

				kind := startupKind{
					source: segmenttest.NewMemorySource(map[string][]string{segBeta: {userID}}),
					dials:  &atomic.Int32{},
					connected: make(
						chan struct{},
					),
					once:      &sync.Once{},
					failFirst: tt.failFirst,
					failClass: tt.failClass,
				}
				deps.SegmentKinds = []segmentstore.Kind{kind}

				gate := segmentGate{ticks: make(chan struct{})}
				deps.SegmentWait = gate.wait

				doc := "version: 2\nstartTimeout: 1m\nconnections:\n  " + connName + ": {type: file, path: \"" + dir + "\"}\n" +
					"  store: {type: redis, addresses: [\"127.0.0.1:1\"]" + startupKey(
					tt.mode,
				) + "}\n" +
					quietTail(
						"    - {connection: "+connName+", prefix: flagsets/}\n",
						"",
					)

				harness.start(t, parse(t, doc, opts), deps)
				harness.settle(t)

				answer := func() readyAnswer {
					probes := corehttp.NewReadiness(harness.core)
					code, body := probes.Ready()
					liveCode, _ := probes.Live()
					startCode, _ := probes.Started()

					return readyAnswer{code: code, reason: body.Reason, liveCode: liveCode, startCode: startCode}
				}

				if tt.never || tt.line {
					assertEnded(t, tt.never, failedClass(tt.failClass), harness.runDone, answer, logs)

					return
				}

				got := startupWant{before: answer()}

				if tt.skipped {
					// nothing waits for the store, which never connects
					got.after = got.before
					got.value, _ = harness.value("key-one")
					assert.Equal(t, tt.want, got)

					return
				}

				<-kind.connected

				// the segment loop runs the Init of the store at its next tick: the check of the connection ends there
				gate.tickUntil(t, "the relay is ready", func() bool {
					synctest.Wait()

					return answer().code == http.StatusOK
				})

				got.after = answer()
				got.value, _ = harness.value("key-one")
				assert.Equal(t, tt.want, got)
			})
		})
	}
}

// startupKey is the startup setting of the connection in the file, nothing for an absent one.
func startupKey(mode string) string {
	if mode == "" {
		return ""
	}

	return ", startup: " + mode
}

// assertCheckLine asserts the warning of the failed check of the connection: its message and its fields.
func assertCheckLine(t *testing.T, logs string) {
	t.Helper()

	for line := range strings.SplitSeq(logs, "\n") {
		var rec map[string]any
		if jsonv2.Unmarshal([]byte(line), &rec, jsonkit.Lenient()) != nil || rec["msg"] != "connection check failed" {
			continue
		}

		assert.Equal(t, "WARN", rec["level"])
		assert.Equal(t, "store", rec["connection"])
		assert.Equal(t, "redis", rec["kind"])
		assert.Equal(t, "127.0.0.1:1", rec["endpoint"])
		assert.Equal(t, "refused", rec["error"])
		assert.Contains(t, rec, "cause")
		assert.Contains(t, rec, "duration")

		return
	}

	assert.Fail(t, "no connection check failed line", logs)
}

// failedClass is the class of the failed dials of a row: refused when the row names none.
func failedClass(class connectcheck.Class) connectcheck.Class {
	if class == "" {
		return connectcheck.ClassRefused
	}

	return class
}

// assertEnded asserts a row that ends without a readiness change: the start failed on the gated connection (never), or
// nothing held the start and the failed check was still logged, at its bound, with the same line and fields as without
// the option.
func assertEnded(
	t *testing.T,
	never bool,
	wantClass connectcheck.Class,
	runDone <-chan error,
	answer func() readyAnswer,
	logs *syncBuffer,
) {
	t.Helper()

	if never {
		// while the check retries the probes are not 200; after the start failed they still are not
		held := answer()
		assert.Equal(t, http.StatusServiceUnavailable, held.code)
		assert.Equal(t, http.StatusServiceUnavailable, held.liveCode)
		assert.Equal(t, http.StatusServiceUnavailable, held.startCode)

		assertStartCheckError(t, <-runDone, wantClass)

		ended := answer()
		assert.Equal(t, http.StatusServiceUnavailable, ended.code, "the ready probe is never 200")
		assert.Equal(t, http.StatusServiceUnavailable, ended.liveCode, "the live probe is never 200")
		assert.Equal(t, http.StatusServiceUnavailable, ended.startCode, "the startup probe is never 200")

		return
	}

	time.Sleep(time.Hour)
	synctest.Wait()

	assert.Equal(t, http.StatusOK, answer().code)
	assert.Equal(t, http.StatusOK, answer().liveCode)
	assertCheckLine(t, logs.String())
}

// assertStartCheckError asserts the error of a start that failed on a connection: it names the connection.
func assertStartCheckError(t *testing.T, err error, class connectcheck.Class) {
	t.Helper()

	require.ErrorIs(t, err, relaycore.ErrStartFailed)
	require.ErrorIs(t, err, connectcheck.ErrStartCheck)
	require.ErrorContains(t, err, `connection "store" (redis at 127.0.0.1:1)`)
	assert.ErrorContains(t, err, "error="+string(class))
}
