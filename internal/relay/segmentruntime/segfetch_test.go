package segmentruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The views of a runtime name the segments they serve and the connections they use, sorted and without repeats; no view
// is nothing.
func TestNamesAndConnectionNames(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	view := viewSet(t, &memBinder{source: source}, lookupDoc).Segments.View

	tests := []struct {
		name            string
		views           []*segmentruntime.View
		wantNames       []string
		wantConnections []string
	}{
		{name: "no view"},
		{
			name: "the same view twice", views: []*segmentruntime.View{view, view},
			wantNames: []string{audienceSegmentName}, wantConnections: []string{connAudiences},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantNames, segmentruntime.Names(tt.views))
			assert.Equal(t, tt.wantConnections, segmentruntime.ConnectionNames(tt.views))
		})
	}
}

// Fetch answers like Contains, and when the relay exports traces the batch is one span that counts the lookups and
// names the connections, never a segment or an identifier.
func TestView_Fetch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		ids        []string
		wantResult string
		wantStates []segment.State
	}{
		{
			name: resultAnswered, ids: []string{memberAlice, memberBob}, wantResult: resultAnswered,
			wantStates: []segment.State{segment.Member, segment.NotMember},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			env := &segmentruntime.Env{
				Binder: &memBinder{source: source}, Traced: true,
				Tracing: tracing.Providers{TracerProvider: provider},
			}
			view := viewSetWith(t, env, lookupDoc).Segments.View

			lookups := make([]segment.Lookup, len(tt.ids))
			for i, id := range tt.ids {
				lookups[i] = segment.Lookup{Segment: audienceSegmentName, ID: id}
			}

			require.NoError(t, view.Fetch(t.Context(), lookups))

			for i := range lookups {
				assert.Equal(t, tt.wantStates[i], lookups[i].State)
			}

			spans := recorder.Ended()
			require.Len(t, spans, 1)
			assert.Equal(t, "segmentLookups", spans[0].Name())
			assert.Contains(t, spans[0].Attributes(), attribute.String("semaphore.segment.result", tt.wantResult))
			assert.Contains(t, spans[0].Attributes(), attribute.Int("semaphore.segment.lookups", len(tt.ids)))
		})
	}
}

func viewSetWith(t *testing.T, env *segmentruntime.Env, doc string) *flagruntime.FlagSet {
	t.Helper()

	return buildAndCommit(t, viewBuilderWith(t, env), viewContent(t, doc)).Runtime.FlagSets["a"]
}
