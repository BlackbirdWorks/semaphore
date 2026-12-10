package segmentruntime_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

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
	_ string, _ segment.MissingKey, _ []segmentruntime.BoundDefinition,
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
		moreCalls    bool  // the poll tries again at each tick: how many depends on when the binding is built
		wantReported int
	}{
		{name: "works at once: one call, nothing reported", ticks: 12, wantCalls: 1},
		{name: "fails once, then works: two calls, one report", failures: 1, ticks: 12, wantCalls: 2, wantReported: 1},
		{
			name: "fails for ever: tried again at each poll, reported once", failures: 1000, ticks: 12, moreCalls: true,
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

			rig.tick.tick(t, tt.ticks)

			if tt.moreCalls {
				assert.Greater(t, binder.calls.Load(), int32(2), "calls of Init")
			} else {
				assert.Equal(t, tt.wantCalls, binder.calls.Load(), "calls of Init")
			}

			assert.Len(t, rig.drained(), tt.wantReported, "failures reported")
		})
	}
}
