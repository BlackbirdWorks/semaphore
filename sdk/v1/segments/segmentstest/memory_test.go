package segmentstest_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestMemory_contract(t *testing.T) {
	t.Parallel()

	segmentstest.RunContract(t, func(*testing.T) store.Store { return segmentstest.NewMemory() })
}
