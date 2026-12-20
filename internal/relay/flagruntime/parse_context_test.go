package flagruntime_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

type probeKey struct{}

// probeHandler records the value that the context of each log call carries under probeKey: the logger asks the handler
// whether it is enabled with that context, before it builds the record.
type probeHandler struct {
	slog.Handler

	seen *[]any
	mu   *sync.Mutex
}

func (h probeHandler) Enabled(ctx context.Context, _ slog.Level) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	*h.seen = append(*h.seen, ctx.Value(probeKey{}))

	return true
}

// The warning of the validation of a flag (a rule that uses a segment nobody defines) is logged with the context of
// the build that parsed the flag: the parse chain passes it down, it does not start a context of its own.
func TestBuilder_Build_ValidationLogsWithTheContextOfTheBuild(t *testing.T) {
	t.Parallel()

	const probe = "round-17"

	tests := []struct {
		wantProbe any
		name      string
		withValue bool
	}{
		{name: "a context with a value", withValue: true, wantProbe: probe},
		{name: "a context without the value", wantProbe: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := probeHandler{Handler: slog.DiscardHandler, seen: &[]any{}, mu: &sync.Mutex{}}
			// the service defines the segment staff only
			catalog, err := segment.NewCatalog(segment.Definition{Name: "staff"})
			require.NoError(t, err)

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(handler)), flagdef.WithSegments(catalog))
			t.Cleanup(svc.Close)

			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
			// the flag uses the segment beta, the segments object defines only staff
			all := objs{
				"f1": obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
				"f2": flagsObj(1, "z"),
				segObject: segObj(
					"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: staff\n    members: [alice]\n",
				),
				setsName: withSegmentSources(t),
			}

			ctx := context.Background()
			if tt.withValue {
				ctx = context.WithValue(ctx, probeKey{}, probe)
			}

			_, err = builder.Build(ctx, content(1, all))
			require.NoError(t, err)

			handler.mu.Lock()
			defer handler.mu.Unlock()

			require.NotEmpty(t, *handler.seen, "the validation warns about the undefined segment")

			for _, got := range *handler.seen {
				assert.Equal(t, tt.wantProbe, got)
			}
		})
	}
}
