package segmenttest_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// TestRunNoChange runs the suite against the in-memory store, which passes it.
func TestRunNoChange(t *testing.T) {
	t.Parallel()

	segmenttest.RunNoChange(t, func(*testing.T) store.Store { return segmentstest.NewMemory() })
}
