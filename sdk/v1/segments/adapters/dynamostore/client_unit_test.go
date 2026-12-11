//go:build !docker

package dynamostore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
)

// newClient is a fresh in-memory table, which refuses every call outside the documented writer actions.
func newClient(t *testing.T) (dynamostore.API, string) {
	t.Helper()

	return newFake(dynamostore.RequiredActions()), "segments"
}
