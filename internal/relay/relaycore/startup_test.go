package relaycore_test

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// userID is the member of the segment.
const userID = "user"

// startupKind is a kind of segment store (the type redis) whose first dials are refused: the store accepts from the
// dial after failFirst failures (a negative number: never).
type startupKind struct {
	source    *segmenttest.MemorySource
	dials     *atomic.Int32
	connected chan struct{}
	once      *sync.Once
	failFirst int32
}

func (startupKind) Type() string { return bootstrap.TypeRedis }

func (startupKind) Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{Provider: lookupCaps{}, Source: snapshotCaps{}, Versioner: snapshotCaps{}}
}

func (k startupKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{Dial: func(context.Context) (segmentstore.Handle, error) {
		n := k.dials.Add(1)
		if k.failFirst < 0 || n <= k.failFirst {
			return nil, connectcheck.Fail(connectcheck.ClassRefused)
		}

		k.once.Do(func() { close(k.connected) })

		return startupHandle{source: k.source}, nil
	}}
}

type startupHandle struct{ source *segmenttest.MemorySource }

func (h startupHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: initProvider{h.source}, Versioner: h.source, Source: h.source}, nil
}

func (startupHandle) Close() error { return nil }

// initProvider is a lookup provider that has an Init, like the real stores: its first run proves the store.
type initProvider struct{ *segmenttest.MemorySource }

func (p initProvider) Capabilities() segment.Capabilities {
	caps := p.MemorySource.Capabilities()
	caps.Initializer = initOK{}

	return caps
}

type initOK struct{}

func (initOK) Init(context.Context) error { return nil }

type readyAnswer struct {
	reason string
	code   int
}

type startupWant struct {
	value  any
	before readyAnswer
	after  readyAnswer
}

// A connection that says startup: wait or fail holds the readiness (reason waiting-for-connections) until its store
// answered: wait is ready then, with the real membership at the first evaluation; fail ends the run with
// ErrStartFailed when no check passes inside startTimeout; a gated connection that no segment uses is dialled at once.
func TestStartup_GatedConnection(t *testing.T) {
	t.Parallel()

	waiting := readyAnswer{code: http.StatusServiceUnavailable, reason: corehttp.ReasonWaitingForConnections}
	ready := readyAnswer{code: http.StatusOK}

	tests := map[string]struct {
		mode      string
		want      startupWant
		failFirst int32
		segments  bool
		never     bool
		skipped   bool
	}{
		"wait, store accepts after three dials, first evaluation is a member": {
			mode: "wait", failFirst: 3, segments: true, want: startupWant{before: waiting, after: ready, value: 1},
		},
		"fail, store accepts after three dials": {
			mode: "fail", failFirst: 3, segments: true, want: startupWant{before: waiting, after: ready, value: 1},
		},
		"wait, nothing binds the connection, store reachable: ready at once": {
			mode: "wait", want: startupWant{before: ready, after: ready, value: 1},
		},
		"skip, store never answers: ready, nothing held": {
			mode: "skip", failFirst: -1, want: startupWant{before: ready, after: ready, value: 1}, skipped: true,
		},
		"fail, store never answers": {mode: "fail", failFirst: -1, segments: true, never: true},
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

				kind := startupKind{
					source: segmenttest.NewMemorySource(map[string][]string{segBeta: {userID}}), dials: &atomic.Int32{},
					connected: make(chan struct{}), once: &sync.Once{}, failFirst: tt.failFirst,
				}
				deps.SegmentKinds = []segmentstore.Kind{kind}

				gate := segmentGate{ticks: make(chan struct{})}
				deps.SegmentWait = gate.wait

				doc := "version: 2\nstartTimeout: 1m\nconnections:\n  " + connName + ": {type: file, path: \"" + dir + "\"}\n" +
					"  store: {type: redis, addresses: [\"127.0.0.1:1\"], startup: " + tt.mode + "}\n" +
					quietTail(
						"    - {connection: "+connName+", prefix: flagsets/}\n",
						"",
					)

				harness.start(t, parse(t, doc, opts), deps)
				harness.settle(t)

				if tt.never {
					assert.ErrorIs(t, <-harness.runDone, relaycore.ErrStartFailed)

					return
				}

				answer := func() readyAnswer {
					code, body := corehttp.NewReadiness(harness.core).Ready()

					return readyAnswer{code: code, reason: body.Reason}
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
