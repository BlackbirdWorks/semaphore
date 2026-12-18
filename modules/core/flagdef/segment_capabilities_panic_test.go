package flagdef_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// capabilitiesPanicProvider answers every lookup with Member and panics when it is asked for its capabilities.
type capabilitiesPanicProvider struct {
	calls atomic.Int64
}

func (p *capabilitiesPanicProvider) Contains(_ context.Context, lookups []segment.Lookup) error {
	p.calls.Add(1)

	for i := range lookups {
		lookups[i].State = segment.Member
	}

	return nil
}

func (*capabilitiesPanicProvider) Capabilities() segment.Capabilities { panic("capabilities crashed") }

// TestSegmentCapabilitiesPanic: a panic of Capabilities() is the failure of a provider on every path: the one after
// the request has ended (asked before the call) and the one after the call (the stale report), for both query formats.
func TestSegmentCapabilitiesPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		ended     bool
		query     string
		wantCalls int64
	}{
		{name: "nikunjy, request ended", query: nikunjyInclude, ended: true},
		{name: "json, request ended", query: jsonInclude, ended: true},
		{name: "nikunjy, request live", query: nikunjyInclude, wantCalls: 1},
		{name: "json, request live", query: jsonInclude, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reqCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.ended {
				cancel()
			}

			svc, flag := matrixFlag(t, segment.OnErrorUnknown, tt.query, nil)
			provider := &capabilitiesPanicProvider{}

			_, details := flag.Value("f", ffcontext.NewEvaluationContext(keyAlice), flagdef.Context{
				Service: svc, Segments: provider, RequestContext: reqCtx,
			})

			assert.Equal(t, segment.StatusStoreError, details.SegmentStatus)
			assert.Equal(t, variantOff, details.Variant, "a provider that panicked answers nothing")
			assert.Equal(t, tt.wantCalls, provider.calls.Load())
		})
	}
}
