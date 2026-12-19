package snapshot_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
)

func TestHolderAnswerEither(t *testing.T) {
	t.Parallel()

	type row struct {
		name         string
		holder       func(*testing.T) *snapshot.Holder
		first, other string
		want         segment.State
		wantStatus   segment.Status
	}

	healthy, stale, never := segment.StatusHealthy, segment.StatusStale, segment.StatusStoreError
	tests := []row{
		{"first", loadedHolder, answerMember, "x", segment.Member, healthy},
		{"second", loadedHolder, "x", answerMember, segment.Member, healthy},
		{"neither", loadedHolder, "x", "y", segment.NotMember, healthy},
		{"stale", staleHolder, "x", answerMember, segment.Member, stale},
		{"never loaded", neverLoaded, "x", "y", segment.Unknown, never},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			state, status := tt.holder(t).AnswerEither(tt.first, tt.other)

			assert.Equal(t, tt.want, state)
			assert.Equal(t, tt.wantStatus, status)
		})
	}
}

// Both forms are asked of one set: with the two sets {alice} and {Alice} swapped in turn, "Alice" in either form is
// found in whichever set is held, never missed in both.
func TestHolderAnswerEitherReadsOneGeneration(t *testing.T) {
	t.Parallel()

	const (
		swaps   = 2000
		readers = 8
	)

	holder, src := loaded(t, answerMember)
	done := make(chan struct{})
	bad := make(chan segment.State, readers)

	var wait sync.WaitGroup

	for range readers {
		wait.Go(func() { askUntil(done, bad, holder) })
	}

	for i := 0; i < swaps && len(bad) == 0; i++ {
		src.Set(segAlpha, []string{[]string{"Alice", answerMember}[i%2]})
		require.NoError(t, holder.Refresh(context.Background()))
	}

	close(done)
	wait.Wait()
	close(bad)

	for state := range bad {
		assert.Fail(t, "a miss in both forms", "state %s", state)
	}
}

// askUntil asks for both forms until done is closed and reports the first answer that is not Member.
func askUntil(done <-chan struct{}, bad chan<- segment.State, holder *snapshot.Holder) {
	for {
		select {
		case <-done:
			return
		default:
		}

		if state, _ := holder.AnswerEither(answerMember, "Alice"); state != segment.Member {
			bad <- state

			return
		}
	}
}
