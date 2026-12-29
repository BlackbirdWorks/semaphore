package exporter_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
)

// FlushSoon writes what is queued without waiting for the flush interval.
func TestManager_FlushSoon(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		events       int
		wantExported int
	}{
		{name: "queued events are written", events: 3, wantExported: 3},
		{name: "nothing queued, nothing written"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				exp := &mock.Exporter{Bulk: true}
				mgr := exporter.NewManager[*exporter.FeatureEvent](
					[]exporter.Config{{
						Exporter: exp, FlushInterval: time.Hour, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0,
						MaxBytes: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
					}}, time.Hour, nil)

				mgr.Start()

				for range tt.events {
					mgr.AddEvent(new(exporter.FeatureEvent))
				}

				synctest.Wait()
				require.Empty(t, exp.GetExportedEvents())

				mgr.FlushSoon()
				synctest.Wait()

				assert.Len(t, exp.GetExportedEvents(), tt.wantExported)
				require.NoError(t, mgr.Stop(context.Background()))
			})
		})
	}
}
