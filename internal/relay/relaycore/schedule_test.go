package relaycore_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const scheduledFlag = flagName + `:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: w}
`

// The loop of the schedule ticks hands the time of the relay clock to the engine: a step that takes effect between two
// ticks reaches the change hook (the streams and the notifiers) as one change of its flag set, with no change of the
// content behind it; a tick with no step due gives none.
func TestCore_ScheduledStepIsBroadcast(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)

	changes := make(chan flagruntime.Change, 16)
	times := make(chan time.Time)

	var clockNow atomic.Pointer[time.Time]

	deps.Broadcast = func(change flagruntime.Change) { changes <- change }
	deps.Now = func() time.Time { return *clockNow.Load() }
	// each wait of the loop takes the next time from the test: the tick that follows reads it
	deps.ScheduleWait = func(ctx context.Context, _ time.Duration, _ <-chan struct{}) error {
		select {
		case next := <-times:
			clockNow.Store(&next)

			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	hourAt := func(hour int) time.Time { return time.Date(2030, time.January, 1, hour, 0, 0, 0, time.UTC) }

	// the clock at the start of the loop: its first tick runs at once and records this time
	start := hourAt(11)
	clockNow.Store(&start)

	publication := twoSets(t, filePut(t, dir))
	publication.flags[objA] = []byte(scheduledFlag)
	publication.publish()

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	// the two flag sets of the first generation
	for range 2 {
		select {
		case change := <-changes:
			assert.NotEmpty(t, change.Diff.Added)
		case <-time.After(waitBound):
			require.FailNow(t, "the change of the first generation did not arrive")
		}
	}

	// a tick before the date; the next wait comes after it ended
	times <- hourAt(11)

	times <- hourAt(11)

	assert.Empty(t, changes, "no step is due before the date")

	// the tick that crosses the date; the next wait comes after it ended
	times <- hourAt(12)

	times <- hourAt(12)

	select {
	case change := <-changes:
		assert.Equal(t, "one", change.FlagSet)
		assert.Equal(t, []string{flagName}, sortedNames(change.Diff.Updated))
		assert.Empty(t, change.Diff.Added)
		assert.Empty(t, change.Diff.Deleted)
	case <-time.After(waitBound):
		require.FailNow(t, "the scheduled step was not broadcast")
	}

	times <- hourAt(13)

	times <- hourAt(13)

	assert.Empty(t, changes, "a step is announced once")
}

func sortedNames[V any](m map[string]V) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}

	return names
}

// The first tick of the loop records the time at which the loop starts: a step that falls between that time and the
// first interval is news at the first tick that follows, not lost because the first tick only recorded its time.
func TestCore_ScheduledStepInTheFirstSecondIsBroadcast(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)

	changes := make(chan flagruntime.Change, 16)
	times := make(chan time.Time)

	var clockNow atomic.Pointer[time.Time]

	deps.Broadcast = func(change flagruntime.Change) { changes <- change }
	deps.Now = func() time.Time { return *clockNow.Load() }
	deps.ScheduleWait = func(ctx context.Context, _ time.Duration, _ <-chan struct{}) error {
		select {
		case next := <-times:
			clockNow.Store(&next)

			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// half a second before the date of the step
	start := time.Date(2030, time.January, 1, 11, 59, 59, int(500*time.Millisecond), time.UTC)
	clockNow.Store(&start)

	publication := twoSets(t, filePut(t, dir))
	publication.flags[objA] = []byte(scheduledFlag)
	publication.publish()

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	for range 2 {
		select {
		case change := <-changes:
			assert.NotEmpty(t, change.Diff.Added)
		case <-time.After(waitBound):
			require.FailNow(t, "the change of the first generation did not arrive")
		}
	}

	// the first interval ends half a second after the date
	times <- time.Date(2030, time.January, 1, 12, 0, 0, int(500*time.Millisecond), time.UTC)

	select {
	case change := <-changes:
		assert.Equal(t, "one", change.FlagSet)
		assert.Equal(t, []string{flagName}, sortedNames(change.Diff.Updated))
		assert.Empty(t, change.Diff.Added)
		assert.Empty(t, change.Diff.Deleted)
	case <-time.After(waitBound):
		require.FailNow(t, "the step of the first second was not broadcast")
	}
}

// A scheduled step that takes effect gives one root span of its own: named "<component> <operation>" with the
// component once, a trace of its own, and the attributes that tell background work from a request.
func TestCore_ScheduleSpan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantName      string
		wantWork      string
		wantComponent string
		wantFlagSets  int64
	}{
		{
			name: "a step took effect", wantName: "schedule tick", wantWork: "background",
			wantComponent: "schedule", wantFlagSets: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			opts := secretOptions(map[string]string{hookEnv: deadURL})
			deps, harness := newDeps(t, opts)
			sink := newSpanSink(t)
			sink.tune(deps)

			changes := make(chan flagruntime.Change, 16)
			times := make(chan time.Time)

			var clockNow atomic.Pointer[time.Time]

			deps.Broadcast = func(change flagruntime.Change) { changes <- change }
			deps.Now = func() time.Time { return *clockNow.Load() }
			deps.ScheduleWait = func(ctx context.Context, _ time.Duration, _ <-chan struct{}) error {
				select {
				case next := <-times:
					clockNow.Store(&next)

					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			hourAt := func(hour int) time.Time { return time.Date(2030, time.January, 1, hour, 0, 0, 0, time.UTC) }
			start := hourAt(11)
			clockNow.Store(&start)

			publication := twoSets(t, filePut(t, dir))
			publication.flags[objA] = []byte(scheduledFlag)
			publication.publish()

			harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)

			// the tick that crosses the date; the next wait comes after it ended
			times <- hourAt(12)

			times <- hourAt(12)

			var ended []sdktrace.ReadOnlySpan

			for _, span := range sink.Ended() {
				if span.InstrumentationScope().Name == tracing.ScopeName && span.Name() == tt.wantName {
					ended = append(ended, span)
				}
			}

			require.Len(t, ended, 1)

			span := ended[0]
			assert.False(t, span.Parent().IsValid(), "a root span")
			assert.Equal(t, trace.SpanKindInternal, span.SpanKind())
			assert.Contains(t, span.Attributes(), attribute.String("semaphore.work", tt.wantWork))
			assert.Contains(t, span.Attributes(), attribute.String("semaphore.component", tt.wantComponent))
			assert.Contains(t, span.Attributes(), attribute.Int64("semaphore.schedule.flagsets", tt.wantFlagSets))
		})
	}
}
