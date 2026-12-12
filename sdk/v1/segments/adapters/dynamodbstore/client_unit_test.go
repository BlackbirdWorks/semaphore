//go:build !docker

package dynamodbstore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
)

// newClient is a fresh in-memory table, which refuses every call outside the documented writer actions.
func newClient(t *testing.T) (*fakeDynamo, string) {
	t.Helper()

	return newFake(dynamodbstore.RequiredActions()), "segments"
}
