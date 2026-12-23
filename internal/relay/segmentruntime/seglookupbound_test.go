package segmentruntime_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// stuckProvider is a store client that blocks where its context does not reach (valkey-go waiting for room in the ring
// of a connection that does not answer): Contains returns only when release is closed.
type stuckProvider struct {
	segment.NoCapabilities

	entered chan struct{}
	release chan struct{}
}

type stuckBinder struct {
	provider *stuckProvider
	bound    time.Duration
}

func (p *stuckProvider) Contains(context.Context, []segment.Lookup) error {
	select {
	case p.entered <- struct{}{}:
	default:
	}

	<-p.release

	return nil
}

func (b *stuckBinder) Bind(
	string,
	[]segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	source := segmenttest.NewMemorySource(nil)

	return &segmentruntime.Binding{
		Provider: b.provider, Versioner: source, Source: source, LookupBound: b.bound,
	}, nil
}

// The wait of an evaluation for a lookup ends at the smaller of the lookupTimeout of the connection (the bound of the
// binding) and the call timeout of the resolver, plus DefaultWaitGrace when the store client blocks where its context
// does not reach: the lookup is unknown and the evaluation answers (the default of the flag). The bubble has its own
// clock, so the time the evaluation waited is exact.
func TestSegmentLookupBoundEndsTheWaitOfAnEvaluation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		bound       time.Duration
		callTimeout time.Duration
		wantWaited  time.Duration
	}{
		{
			name:        "a bound shorter than the call timeout",
			bound:       20 * time.Millisecond,
			callTimeout: time.Hour,
			wantWaited:  20 * time.Millisecond,
		},
		{
			name:        "a bound longer than the call timeout",
			bound:       time.Hour,
			callTimeout: 30 * time.Millisecond,
			wantWaited:  30 * time.Millisecond,
		},
		{name: "no bound", callTimeout: 40 * time.Millisecond, wantWaited: 40 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				provider := &stuckProvider{entered: make(chan struct{}, 1), release: make(chan struct{})}

				t.Cleanup(func() { close(provider.release) })

				timeout := bootstrap.Duration(tt.callTimeout)
				env := &segmentruntime.Env{
					Binder:   &stuckBinder{provider: provider, bound: tt.bound},
					Resolver: &bootstrap.SegmentResolver{CallTimeout: &timeout},
				}
				set := viewSetWith(t, env, lookupDoc)
				eval := flagruntime.NewEvaluator(newService(t), nil)

				started := time.Now()
				got, err := eval.BoolVariationDetails(
					t.Context(), set, audienceFlag, ffcontext.NewEvaluationContext(memberAlice), false,
				)

				require.NoError(t, err)
				assert.False(t, got.Value, "the lookup is unknown: the default of the flag")
				assert.Equal(t, tt.wantWaited+resolver.DefaultWaitGrace, time.Since(started))
			})
		})
	}
}
