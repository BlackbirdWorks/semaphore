package segmentruntime_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// holdBinder is a store whose lookup of the id held does not end until release is closed.
type holdBinder struct{ release, entered chan struct{} }

func (b holdBinder) Bind(string, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: b}, nil
}

func (holdBinder) Capabilities() segment.Capabilities { return segment.Capabilities{} }

func (b holdBinder) Contains(_ context.Context, lookups []segment.Lookup) error {
	if lookups[0].ID == memberAlice {
		b.entered <- struct{}{}

		<-b.release
	}

	for i := range lookups {
		lookups[i].State = segment.NotMember
	}

	return nil
}

// The two lines of the limit of a connection are written to the logger of the segments, at its level and in its format.
func TestEnv_LimitLinesGoToTheLogger(t *testing.T) {
	t.Parallel()

	// the quiet period after the last refusal is on the clock of the process
	clocktest.Isolated(t, testLimitLines)
}

func testLimitLines(t *testing.T, clk *clocktest.Control) {
	t.Helper()

	const (
		over  = `"msg":"segment lookups are over the concurrency limit of the connection`
		again = `"msg":"segment lookups are within the concurrency limit of the connection again`
	)

	tests := []struct {
		name                string
		level               slog.Level
		wantOver, wantAgain int
	}{
		{name: "at info", level: slog.LevelInfo, wantOver: 1, wantAgain: 1},
		{name: "at warn", level: slog.LevelWarn, wantOver: 1},
		{name: "at error", level: slog.LevelError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var lines strings.Builder

			limit := 1
			store := holdBinder{release: make(chan struct{}), entered: make(chan struct{}, 1)}
			env := &segmentruntime.Env{
				Binder: store,
				Logger: slog.New(slog.NewJSONHandler(&lines, &slog.HandlerOptions{Level: tt.level})),
				Resolver: &bootstrap.SegmentResolver{Default: bootstrap.SegmentTuning{
					Concurrency: bootstrap.SegmentConcurrency{Limit: &limit},
				}},
			}
			view := viewSetWith(t, env, lookupDoc).Segments.View
			ask := func(id string) error {
				return view.Contains(t.Context(), []segment.Lookup{{Segment: audienceSegmentName, ID: id}})
			}

			first := make(chan error, 1)

			go func() { first <- ask(memberAlice) }()

			<-store.entered
			require.ErrorIs(t, ask(memberBob), resolver.ErrOverLimit)
			close(store.release)
			require.NoError(t, <-first)

			clk.StepElapsed(10 * time.Second)
			require.NoError(t, ask("carol"))

			assert.Equal(t, tt.wantOver, strings.Count(lines.String(), over))
			assert.Equal(t, tt.wantAgain, strings.Count(lines.String(), again))

			if tt.wantOver > 0 {
				assert.Contains(t, lines.String(), `"level":"WARN"`)
				assert.Contains(t, lines.String(), `"connection":"audiences","limit":1`)
			}
		})
	}
}
