package storekit_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

var errAsked = errors.New("asked")

// Answers that note their waits while requests ask leave the latest end, whatever the order. The race detector holds
// the locking of the hold to account.
func TestHold_Extend(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		answers  int
		wantLeft time.Duration
	}{
		{name: "concurrent answers and requests", answers: 64, wantLeft: 64 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				hold  storekit.Hold
				group sync.WaitGroup
			)

			start := clock.Now()
			gate := make(chan struct{})

			for n := 1; n <= tt.answers; n++ {
				group.Go(func() {
					<-gate
					hold.Extend(start, time.Duration(n)*time.Minute, errAsked)
				})
				group.Go(func() {
					<-gate

					err := hold.Refuse(start, start)
					if err != nil {
						assert.ErrorIs(t, err, errAsked)
					}
				})
			}

			close(gate)
			group.Wait()

			err := hold.Refuse(start, start)

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			require.ErrorIs(t, err, errAsked)
			assert.Equal(t, tt.wantLeft, fetch.RetryAfter)
		})
	}
}
