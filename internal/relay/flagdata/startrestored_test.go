package flagdata_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// The flag set of the `flags` block is restored from the cache directory and its read is cut at the start deadline. The
// block is no expected source. What is served is the same whether the run handles the events of the cut pass or the
// timer of the bound first.
func TestConsumer_Run_RestoredBlockAtBoundInEveryOrder(t *testing.T) {
	t.Parallel()

	ref := flagsource.BootstrapRef()
	set := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
	set.Set = ref

	restored := restoredOf(generationOf(t, set, passOf([]flagsource.Ref{ref})))
	unreadable := flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref, Reason: flagsource.ReasonTimeout, Detail: textDown,
	}
	cut := []flagsource.Event{unreadable, passOf([]flagsource.Ref{ref})}

	tests := []struct {
		name           string
		expected       []flagsource.Scope
		before         []flagsource.Event // wait in the channel when the bound is seen
		after          []flagsource.Event // arrive after the bound
		wantFlagSets   int
		wantGeneration uint64
	}{
		{name: "the events of the cut pass first", before: cut, wantFlagSets: 1, wantGeneration: 1},
		{name: "the timer of the bound first", after: cut, wantFlagSets: 1, wantGeneration: 1},
		{
			name:   "the timer between the flag set file and the end of its pass",
			before: cut[:1], after: cut[1:], wantFlagSets: 1, wantGeneration: 1,
		},
		{
			name:   "the timer between a read flag set file and the end of its pass",
			before: []flagsource.Event{set}, after: []flagsource.Event{passOf([]flagsource.Ref{ref})},
			wantFlagSets: 1, wantGeneration: 1,
		},
		{
			name: "beside an expected source, the events first", expected: []flagsource.Scope{srcPlace()},
			before: cut, wantFlagSets: 1, wantGeneration: 1,
		},
		{
			name: "beside an expected source, the timer first", expected: []flagsource.Scope{srcPlace()},
			after: cut, wantFlagSets: 1, wantGeneration: 1,
		},
		{
			name:   "a pass that lists nothing removes it, the events first",
			before: []flagsource.Event{pass()}, wantGeneration: 2,
		},
		{
			name:  "a pass that lists nothing removes it, the timer first",
			after: []flagsource.Event{pass()}, wantGeneration: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cons := flagdata.New(&flagdata.Config{
					Applier:       &recorder{},
					Now:           newFakeClock().Now,
					StartDeadline: time.Now(),
					Expected:      tt.expected,
				})
				cons.Seed(restored)

				events := make(chan flagsource.Event, len(tt.before))
				for _, event := range tt.before {
					events <- event
				}

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)

				go func() { done <- cons.Run(ctx, events) }()

				synctest.Wait()

				for _, event := range tt.after {
					events <- event

					synctest.Wait()
				}

				status := cons.Status()

				cancel()
				require.NoError(t, <-done)

				assert.Equal(t, tt.wantFlagSets, status.FlagSets)
				assert.Equal(t, tt.wantGeneration, status.Generation)
			})
		})
	}
}
