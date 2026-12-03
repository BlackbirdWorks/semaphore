//go:build docker

package dynamostore_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// TestMain starts the shared gopherstack emulator, which serves DynamoDB, for the docker tests.
func TestMain(m *testing.M) {
	os.Exit(gopherstack.Main(m))
}
