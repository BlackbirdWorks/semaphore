package segmentruntime_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var errProbeDenied = errors.New("the user has no MULTI permission")

// initBinder binds a provider that has an Init: it fails with err for the first failures calls, then works.
type initBinder struct {
	source   *segmenttest.MemorySource
	err      error
	calls    atomic.Int32
	failures int32
}

type initProvider struct {
	*segmenttest.MemorySource

	owner *initBinder
}

func (p initProvider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: p}
}

func (p initProvider) Init(context.Context) error {
	if p.owner.calls.Add(1) <= p.owner.failures {
		return p.owner.err
	}

	return nil
}

func (b *initBinder) Bind(
	_ string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{
		Provider: initProvider{MemorySource: b.source, owner: b}, Versioner: b.source, Source: b.source,
	}, nil
}

// The poll calls Init of the provider of a lookup binding off the request path until it works, reports a failure once,
// and then leaves it: a store whose user lacks a permission is found at the start, not at the first request.
func TestRunVersions_ProbesTheProvider(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		failures     int32
		ticks        int
		wantCalls    int32 // exact: the poll stops after the first success
		wantRetried  bool  // the poll tries again at each tick: Init is called once for each of them, 13 in all
		wantReported int
	}{
		{name: "works at once: one call, nothing reported", ticks: 12, wantCalls: 1},
		{name: "fails once, then works: two calls, one report", failures: 1, ticks: 12, wantCalls: 2, wantReported: 1},
		{
			name:         "fails for ever: tried again at each poll, reported once",
			failures:     1000,
			ticks:        12,
			wantRetried:  true,
			wantReported: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var binder *initBinder

			rig := startLoggedRig(t.Context(), t, lookupDoc, tracing.Providers{},
				func(source *segmenttest.MemorySource) segmentruntime.Binder {
					binder = &initBinder{source: source, err: errProbeDenied, failures: tt.failures}

					return binder
				}, plainLogger)

			rig.source.Set(audienceSegmentName, []string{memberAlice})

			// a request builds the binding; the poll then checks the store
			member, _ := rig.answer(t)
			assert.True(t, member)

			// one tick at a time, each joined with its pass: a tick that meets a pass still running skips the connection, so
			// ticks given together would make the number of calls depend on the scheduling
			for range tt.ticks {
				rig.tick.joined(t, 1)
			}

			rig.tick.joined(t, 1)

			if tt.wantRetried {
				assert.Equal(t, int32(tt.ticks+1), binder.calls.Load(), "calls of Init")
			} else {
				assert.Equal(t, tt.wantCalls, binder.calls.Load(), "calls of Init")
			}

			assert.Len(t, rig.drained(), tt.wantReported, "failures reported")
		})
	}
}

// accelBinder binds a provider with a cache in front of its store. Each check answers the next state of the script (the
// last one for ever); the provider says that a lookup kept the state fresh when traffic is set. The binder counts the
// questions (NeedsAcceleratorCheck) and the checks, each with the number of the tick that it came at.
type accelBinder struct {
	// when gated, the first check tells it has begun and waits to be released: the loop goes on while it takes its time
	reached chan struct{}
	release chan struct{}

	source *segmenttest.MemorySource
	tick   *atomic.Int32
	script []string
	asks   []int
	checks []int

	// lookups go through the cache from the tick trafficFrom up to the tick trafficTo
	trafficFrom, trafficTo int

	mu      sync.Mutex
	noAccel bool
}

type accelProvider struct {
	*segmenttest.MemorySource

	owner *accelBinder
}

func (p accelProvider) Capabilities() segment.Capabilities {
	if p.owner.noAccel {
		return segment.Capabilities{}
	}

	return segment.Capabilities{Accelerator: p}
}

func (p accelProvider) NeedsAcceleratorCheck() bool {
	p.owner.mu.Lock()
	defer p.owner.mu.Unlock()

	p.owner.asks = append(p.owner.asks, int(p.owner.tick.Load()))

	tick := int(p.owner.tick.Load())

	return tick < p.owner.trafficFrom || tick >= p.owner.trafficTo
}

func (p accelProvider) CheckAccelerator(context.Context) string {
	p.owner.mu.Lock()
	defer p.owner.mu.Unlock()

	done := len(p.owner.checks)
	p.owner.checks = append(p.owner.checks, int(p.owner.tick.Load()))

	if done == 0 && p.owner.reached != nil {
		p.owner.mu.Unlock()
		close(p.owner.reached)
		<-p.owner.release
		p.owner.mu.Lock()
	}

	return p.owner.script[min(done, len(p.owner.script)-1)]
}

func (b *accelBinder) Bind(
	_ string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{
		Provider: accelProvider{MemorySource: b.source, owner: b}, Versioner: b.source, Source: b.source,
	}, nil
}

// gaps is the distance between neighbours of the numbers.
func gaps(at []int) []int {
	out := make([]int, 0, len(at))
	for i := 1; i < len(at); i++ {
		out = append(out, at[i]-at[i-1])
	}

	return out
}

// checkSpans counts the spans of the checks of the cache, and those with the error status.
func checkSpans(sink *tracetest.SpanRecorder) (int, int) {
	var spans, failed int

	for _, span := range sink.Ended() {
		if span.Name() != "segments accelerator check" {
			continue
		}

		spans++

		if span.Status().Code == codes.Error {
			failed++
		}
	}

	return spans, failed
}

// The poll checks a cache (DAX) off the request path at one cadence: while the state is not ok, at once, then after 5
// seconds, doubling up to a minute (and from 5 again after an ok); while it is ok, once a minute, and not at all while
// lookups go through the cache. A provider with no cache is never asked. Each tick of the rig is one second.
func TestRunVersions_ChecksTheAccelerator(t *testing.T) {
	t.Parallel()

	failing, ok := segment.AcceleratorFailing, segment.AcceleratorOK

	tests := []struct {
		name        string
		script      []string
		wantGaps    []int
		wantAskGaps []int
		ticks       int
		wantChecks  int
		wantErrors  int
		trafficTo   int
		trafficFrom int
		noAccel     bool
	}{
		{
			name: "down for ten minutes: the wait doubles to a minute, then one a minute after the recovery",
			script: []string{
				failing,
				failing,
				failing,
				failing,
				failing,
				failing,
				failing,
				failing,
				failing,
				ok,
			},
			ticks:       500,
			wantChecks:  12,
			wantErrors:  9,
			wantGaps:    []int{5, 10, 20, 40, 60, 60, 60, 60, 60, 60, 60},
			wantAskGaps: []int{5, 10, 20, 40, 60, 60, 60, 60, 60, 60, 60},
		},
		{
			name:   "ok, then it dies with no traffic: found at the next check, and the wait starts again at 5 seconds",
			script: []string{ok, ok, failing, failing, failing, ok}, ticks: 200,
			wantChecks: 6, wantErrors: 3,
			wantGaps:    []int{60, 60, 5, 10, 20},
			wantAskGaps: []int{60, 60, 5, 10, 20},
		},
		{
			name:   "traffic after the failures: the wait starts again at 5 seconds when the cache fails after it",
			script: []string{failing, failing, failing, failing, failing, ok}, ticks: 130,
			trafficFrom: 20, trafficTo: 60,
			wantChecks: 6, wantErrors: 5,
			wantGaps:    []int{5, 10, 80, 5, 10},
			wantAskGaps: []int{5, 10, 20, 60, 5, 10},
		},
		{
			name:   "ok with lookups going through the cache: asked once a minute, never checked",
			script: []string{ok}, ticks: 200, trafficTo: 1 << 30,
			wantChecks: 0, wantAskGaps: []int{60, 60, 60},
		},
		{
			name:   "no cache: never asked, never checked",
			script: []string{ok}, ticks: 200, noAccel: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			var binder *accelBinder

			rig := startLoggedRig(t.Context(), t, lookupDoc, tracing.New(provider, nil, nil),
				func(source *segmenttest.MemorySource) segmentruntime.Binder {
					binder = &accelBinder{
						source: source, script: tt.script, noAccel: tt.noAccel,
						trafficFrom: tt.trafficFrom, trafficTo: tt.trafficTo,
						tick: new(atomic.Int32),
					}

					return binder
				}, plainLogger)

			rig.source.Set(audienceSegmentName, []string{memberAlice})

			member, _ := rig.answer(t)
			assert.True(t, member)

			for range tt.ticks {
				binder.tick.Add(1)
				rig.tick.joined(t, 1)
			}

			binder.mu.Lock()
			defer binder.mu.Unlock()

			assert.Len(t, binder.checks, tt.wantChecks, "checks")

			if tt.wantGaps != nil {
				assert.Equal(t, tt.wantGaps, gaps(binder.checks), "seconds between the checks")
			}

			if tt.wantAskGaps != nil {
				require.GreaterOrEqual(t, len(binder.asks), len(tt.wantAskGaps)+1, "questions")
				assert.Equal(
					t,
					tt.wantAskGaps,
					gaps(binder.asks)[:len(tt.wantAskGaps)],
					"seconds between the questions",
				)
			}

			if tt.noAccel {
				assert.Empty(t, binder.asks, "questions")
			}

			spans, failed := checkSpans(sink)

			assert.Equal(t, tt.wantChecks, spans, "one span for each check, none for a question")
			assert.Equal(t, tt.wantErrors, failed, "spans of a check that found the cache failing")
		})
	}
}

// The wait before the next check runs from the end of a check, not from the start of the pass: a check that takes 4
// seconds (the loop goes on in that time) is followed by the wait of 5 seconds, 9 after its start.
func TestRunVersions_AcceleratorWaitRunsFromTheEndOfTheCheck(t *testing.T) {
	t.Parallel()

	binder := &accelBinder{
		script: []string{segment.AcceleratorFailing, segment.AcceleratorOK}, tick: new(atomic.Int32),
		reached: make(chan struct{}), release: make(chan struct{}),
	}

	rig := startLoggedRig(t.Context(), t, lookupDoc, tracing.Providers{},
		func(source *segmenttest.MemorySource) segmentruntime.Binder {
			binder.source = source

			return binder
		}, plainLogger)

	rig.source.Set(audienceSegmentName, []string{memberAlice})

	binder.tick.Add(1)
	rig.tick.step(t, 1)
	<-binder.reached

	binder.tick.Add(4)
	rig.tick.step(t, 4)
	close(binder.release)
	rig.tick.joined(t, 0)

	for range 6 {
		binder.tick.Add(1)
		rig.tick.joined(t, 1)
	}

	binder.mu.Lock()
	defer binder.mu.Unlock()

	assert.Equal(t, []int{1, 10}, binder.checks, "the ticks of the checks")
}

// A check of the cache that does not answer does not delay the next pass of the connection: the passes of the next
// ticks run while the check is held.
func TestRunVersions_AcceleratorCheckDoesNotHoldBackThePass(t *testing.T) {
	t.Parallel()

	binder := &accelBinder{
		script: []string{segment.AcceleratorOK}, tick: new(atomic.Int32),
		reached: make(chan struct{}), release: make(chan struct{}),
	}

	rig := startLoggedRig(t.Context(), t, lookupDoc, tracing.Providers{},
		func(source *segmenttest.MemorySource) segmentruntime.Binder {
			binder.source = source

			return binder
		}, plainLogger)

	rig.source.Set(audienceSegmentName, []string{memberAlice})

	binder.tick.Add(1)
	rig.tick.step(t, 1)
	<-binder.reached

	before := rig.tick.passes(connAudiences)

	binder.tick.Add(3)
	rig.tick.step(t, 3)

	assert.Greater(t, rig.tick.passes(connAudiences), before, "a pass started while the check is held")

	close(binder.release)
	rig.tick.joined(t, 0)

	binder.mu.Lock()
	defer binder.mu.Unlock()

	assert.Len(t, binder.checks, 1, "the check that is held is not started again")
}

// A check of the cache that is held is the work of that check: the connection has nothing else due, so the passes of
// the next ticks do not start again just because the deadline of the check has not moved yet. In a minute of ticks (one
// second each) no pass starts but those that the other work of the binding calls for.
func TestRunVersions_AHeldAcceleratorCheckStartsNoPassesOfItsOwn(t *testing.T) {
	t.Parallel()

	const ticks = 60

	binder := &accelBinder{
		script: []string{segment.AcceleratorOK}, tick: new(atomic.Int32),
		reached: make(chan struct{}), release: make(chan struct{}),
	}

	rig := startLoggedRig(t.Context(), t, lookupDoc, tracing.Providers{},
		func(source *segmenttest.MemorySource) segmentruntime.Binder {
			binder.source = source

			return binder
		}, plainLogger)

	rig.source.Set(audienceSegmentName, []string{memberAlice})

	binder.tick.Add(1)
	rig.tick.step(t, 1)
	<-binder.reached

	binder.tick.Add(ticks)

	// one tick at a time, each followed by the end of the pass that it started: a tick that meets a pass that still
	// runs skips the connection, so the number of passes would depend on the scheduling
	started := rig.tick.stepFreed(t, connAudiences, ticks)

	assert.Less(t, started, 3, "passes started while the check is held, in a minute")

	close(binder.release)
	rig.tick.joined(t, 0)
}
