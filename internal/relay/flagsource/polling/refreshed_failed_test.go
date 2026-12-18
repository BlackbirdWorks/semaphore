package polling_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A caller that asked for a pass and waits for the consumer to handle its end counts on [flagsource.Stats].Reports: a
// pass that failed, whatever the class of the failure, has sent the end that names its place as incomplete when
// Refresh returns, and Reports is the number of ends that the consumer was given, no more and no fewer. The failure is
// counted too.
func TestSource_Refresh_FailedPassIsReported(t *testing.T) {
	t.Parallel()

	tests := map[string]error{
		"the place does not exist": fmt.Errorf("list: %w", objectstore.ErrNotFound),
		"access is denied":         &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonDenied},
		"the request timed out": &objectstore.FetchError{
			Err: context.DeadlineExceeded, Reason: objectstore.ReasonTimeout, Retryable: true,
		},
		"the store is down": errDown,
	}

	for name, failure := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store := newGatedStore(nil)
			store.failList, store.failErr = true, failure

			rig := startLanes(t, map[string]*gatedStore{"a": store}, []polling.SourceSpec{
				{Connection: "a", Prefix: setsPrefix},
			})

			// the first look ends with the failure; the pass that Refresh asks for follows it
			end := rig.nextPass(t, func(ev *flagsource.Event) bool { return len(ev.Incomplete) == 1 })
			assert.Equal(t, scopeA(), end.Incomplete[0].Scope)

			before := rig.src.Stats()

			require.Error(t, rig.src.Refresh(t.Context()))

			after := rig.src.Stats()
			assert.Greater(t, after.Failures, before.Failures, "the failed pass is counted")
			assert.Zero(t, after.Passes, "no pass finished")

			ends := uint64(1) // the end that the first look sent, read above

			for len(rig.out) > 0 {
				if (<-rig.out).Kind == flagsource.KindPass {
					ends++
				}
			}

			assert.Equal(t, ends, after.Reports, "Reports is the number of ends of a pass that the consumer was given")

			rig.stop(t)
		})
	}
}
