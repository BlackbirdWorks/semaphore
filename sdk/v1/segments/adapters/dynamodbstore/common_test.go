package dynamodbstore_test

import (
	"context"
	"testing"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// instantCtx is the context of a call whose pauses end at once.
func instantCtx(t *testing.T) context.Context {
	t.Helper()

	return segmentstest.WithInstantWaits(t.Context())
}
