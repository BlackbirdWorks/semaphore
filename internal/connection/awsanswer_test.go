package connection_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/testhelpers/awsanswer"
)

const answerCalls = 3

// TestFactory_AWSConfigKeepsTheConnectionWhenTheAnswerComesFirst sends several requests in a row with the stock AWS
// clients of the configuration the factory builds to a server that answers before it has read the whole body. They
// share one connection. With smithy-go before v1.31.2 (aws/smithy-go issue 719) the SDK closed the connection of
// such a request, and every call opened a new one.
func TestFactory_AWSConfigKeepsTheConnectionWhenTheAnswerComesFirst(t *testing.T) {
	t.Parallel()

	for _, tt := range awsanswer.Scenarios() {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()

			harness := awsanswer.NewRig(t, tt.Protocol, tt.Response)

			fac := connection.New()
			require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

			cfg, err := fac.AWSConfig(t.Context(), "queue")
			require.NoError(t, err)

			harness.Apply(&cfg)

			body := awsanswer.Body()

			for range answerCalls {
				require.NoError(t, tt.Call(t.Context(), cfg, body))

				// the connection is back in the pool of the transport when a read waits on it
				harness.WaitIdle(t)
			}

			assert.Equal(t, int32(1), harness.Connections(), "one connection for every call")
		})
	}
}
