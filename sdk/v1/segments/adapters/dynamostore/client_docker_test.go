//go:build docker

package dynamostore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// newClient is a fresh table on the shared emulator.
func newClient(t *testing.T) (dynamostore.API, string) {
	t.Helper()

	return gopherstack.Connect(t).CreateSegmentTable(t, "writer")
}
