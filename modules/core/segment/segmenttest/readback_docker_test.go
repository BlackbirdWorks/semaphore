//go:build docker

package segmenttest_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// The same rows against a real Valkey server.
func TestRunReadBack_ValkeyServer(t *testing.T) {
	t.Parallel()

	option := segmenttest.StartServer(t, segmenttest.ValkeyImage).ValkeyOption()

	runValkeyReadBack(t, &option)
}
