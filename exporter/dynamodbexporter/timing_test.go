package dynamodbexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// The seal delay of the roll-up is made of the retry interval of the exporter: when the interval changes, the delay
// follows, and the first pass is never due before the last pass that can seal a bucket.
func TestRollUpTiming(t *testing.T) {
	t.Parallel()

	assert.Equal(t, dynamodbexporter.DefaultRetryInterval, dynamoschema.RetryInterval)
	assert.Equal(t, dynamoschema.SealAttempts, int(dynamoschema.SealDelay/dynamodbexporter.DefaultRetryInterval))

	end := time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC)
	wantFirst := end.Add(dynamoschema.Lateness + dynamoschema.SealDelay + dynamoschema.ReplicationMargin)
	assert.Equal(t, wantFirst, dynamoschema.FirstPassAt(end))
}
