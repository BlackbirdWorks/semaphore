package segmentruntime_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// stuckProvider is a store client that blocks where its context does not reach (valkey-go waiting for room in the ring
// of a connection that does not answer): Contains returns only when release is closed.
type stuckProvider struct {
	segment.NoCapabilities

	entered chan struct{}
	release chan struct{}
}

func (p *stuckProvider) Contains(context.Context, []segment.Lookup) error {
	select {
	case p.entered <- struct{}{}:
	default:
	}

	<-p.release

	return nil
}

type stuckBinder struct {
	provider *stuckProvider
	bound    time.Duration
}

func (b *stuckBinder) Bind(string, segment.MissingKey, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	source := segmenttest.NewMemorySource(nil)

	return &segmentruntime.Binding{
		Provider: b.provider, Versioner: source, Source: source, LookupBound: b.bound,
	}, nil
}

// The wait of an evaluation for a lookup ends at the lookupTimeout of the connection, also when the store client
// blocks where its context does not reach and the call timeout of the resolver is far longer: the lookup is unknown and
// the evaluation answers (the default of the flag). Without the bound it waits for the call timeout.
func TestSegmentLookupBoundEndsTheWaitOfAnEvaluation(t *testing.T) {
	t.Parallel()

	const (
		bound       = 20 * time.Millisecond
		hangGuard   = 5 * time.Second
		callTimeout = time.Hour
	)

	tests := []struct {
		name      string
		bound     time.Duration
		wantValue bool
		wantDone  bool
	}{
		{name: "connection bound", bound: bound, wantValue: false, wantDone: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			provider := &stuckProvider{entered: make(chan struct{}, 1), release: make(chan struct{})}
			t.Cleanup(func() { close(provider.release) })

			timeout := bootstrap.Duration(callTimeout)
			env := &segmentruntime.Env{
				Binder:   &stuckBinder{provider: provider, bound: tt.bound},
				Resolver: &bootstrap.SegmentResolver{CallTimeout: &timeout},
			}
			set := viewSetWith(t, env, lookupDoc)
			eval := flagruntime.NewEvaluator(newService(t), nil)

			type result struct {
				value bool
				err   error
			}

			done := make(chan result, 1)

			go func() {
				got, err := eval.BoolVariationDetails(
					t.Context(), set, audienceFlag, ffcontext.NewEvaluationContext(memberAlice), false,
				)
				done <- result{value: got.Value, err: err}
			}()

			select {
			case got := <-done:
				require.NoError(t, got.err)
				assert.Equal(t, tt.wantValue, got.value)
			case <-time.After(hangGuard):
				assert.False(t, tt.wantDone, "the evaluation waits for the call timeout of the resolver")
			}
		})
	}
}
