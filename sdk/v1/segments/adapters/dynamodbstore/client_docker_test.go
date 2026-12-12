//go:build docker

package dynamodbstore_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// newClient is a fresh table on the shared emulator.
func newClient(t *testing.T) (*dynamodb.Client, string) {
	t.Helper()

	return gopherstack.Connect(t).CreateSegmentTable(t, "writer")
}
