package connection_test

import (
	"testing"

	"github.com/aws/smithy-go/middleware"
	"github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
)

// hasBodyStep reports whether the options of a client put the step of pkgs/awsbody in the build step of an operation.
func hasBodyStep(t *testing.T, options []func(*middleware.Stack) error) bool {
	t.Helper()

	stack := middleware.NewStack("operation", http.NewStackRequest)

	for _, option := range options {
		require.NoError(t, option(stack))
	}

	_, found := stack.Build.Get(awsbody.StepID)

	return found
}

// TestFactory_ClientsHideWriteToOfRequestBodies pins that every AWS client the factory hands out, and the
// configuration it gives to the exporters, carry the step of pkgs/awsbody.
func TestFactory_ClientsHideWriteToOfRequestBodies(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("bucket", testS3()))
	require.NoError(t, fac.Set(connDynamo, dynamoSpec()))
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

	tests := []struct {
		options func(t *testing.T) []func(*middleware.Stack) error
		name    string
	}{
		{name: "S3", options: func(t *testing.T) []func(*middleware.Stack) error {
			t.Helper()

			client, err := fac.S3(t.Context(), "bucket")
			require.NoError(t, err)

			return client.Options().APIOptions
		}},
		{name: "DynamoDB", options: func(t *testing.T) []func(*middleware.Stack) error {
			t.Helper()

			client, err := fac.DynamoDB(t.Context(), connDynamo)
			require.NoError(t, err)

			return client.Options().APIOptions
		}},
		{name: "SQS", options: func(t *testing.T) []func(*middleware.Stack) error {
			t.Helper()

			client, err := fac.SQS(t.Context(), "queue")
			require.NoError(t, err)

			return client.Options().APIOptions
		}},
		{name: "the configuration for the exporters", options: func(t *testing.T) []func(*middleware.Stack) error {
			t.Helper()

			cfg, err := fac.AWSConfig(t.Context(), "queue")
			require.NoError(t, err)

			return cfg.APIOptions
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.True(t, hasBodyStep(t, tt.options(t)))
		})
	}
}
