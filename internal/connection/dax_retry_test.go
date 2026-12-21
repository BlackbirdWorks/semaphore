package connection_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/aws/aws-dax-go-v2/dax"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"

	"github.com/blackbirdworks/semaphore/internal/connection"
)

var (
	errBoom       = errors.New("members unreachable")
	errDAXUnknown = &smithy.GenericAPIError{Code: "Unknown", Message: "unknown error: EOF"}
	errDAXDenied  = &smithy.GenericAPIError{Code: "AccessDeniedException"}
)

// fakeDAX is a cluster that answers each call with the next result of its list; a call after the list is a success.
type fakeDAX struct {
	onCall  func(call int)
	results []error
	calls   int
	closed  int
	mu      sync.Mutex
}

func (f *fakeDAX) BatchGetItem(
	context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	err := f.next()
	if err != nil {
		return nil, err
	}

	return &dynamodb.BatchGetItemOutput{}, nil
}

func (f *fakeDAX) Query(
	context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	err := f.next()
	if err != nil {
		return nil, err
	}

	return &dynamodb.QueryOutput{}, nil
}

func (f *fakeDAX) Close() error {
	f.mu.Lock()
	f.closed++
	f.mu.Unlock()

	return nil
}

func (f *fakeDAX) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.calls
}

func (f *fakeDAX) next() error {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.mu.Unlock()

	if f.onCall != nil {
		f.onCall(call)
	}

	if call <= len(f.results) {
		return f.results[call-1]
	}

	return nil
}

func retrySpec(attempts int) *connection.AWSSpec {
	spec := daxSpec("dax://fake:8111")
	spec.Retry.MaxAttempts = attempts

	return spec
}

// The retry and its span are driven through [connection.WithDAXDialer] with a fake cluster: the library gives the code
// Unknown to a pooled connection that the cluster closed, and that is the only error that is tried again, up to
// maxAttempts-1 extra times, with no wait between the attempts. What stays with the emulator rows: the library itself.
func TestDAXClient_Retry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantAttempts string // the attribute dax.attempts
		wantErr      error
		results      []error // the error of each call of the cluster; nil is a success
		maxAttempts  int     // retry.maxAttempts of the connection; zero is the SDK default (3)
		cancelAt     int     // the call after which the caller leaves, zero for never
		wantCalls    int
		wantEvents   int // exception events of the span: one per retried attempt, one for the final failure
		wantStatus   codes.Code
	}{
		{
			name: "Unknown then a success", results: []error{errDAXUnknown, nil}, maxAttempts: 3,
			wantCalls: 2, wantAttempts: "2", wantEvents: 1, wantStatus: codes.Unset,
		},
		{
			name: "Unknown on every attempt", maxAttempts: 3,
			results:   []error{errDAXUnknown, errDAXUnknown, errDAXUnknown, nil},
			wantCalls: 3, wantAttempts: "3", wantEvents: 3, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
		{
			name: "the default is three attempts", results: []error{errDAXUnknown, errDAXUnknown, errDAXUnknown, nil},
			wantCalls: 3, wantAttempts: "3", wantEvents: 3, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
		{
			name: "one attempt means no retry", results: []error{errDAXUnknown, nil}, maxAttempts: 1,
			wantCalls: 1, wantAttempts: "1", wantEvents: 1, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
		{
			name: "another code is not retried", results: []error{errDAXDenied, nil}, maxAttempts: 3,
			wantCalls: 1, wantAttempts: "1", wantEvents: 1, wantStatus: codes.Error, wantErr: errDAXDenied,
		},
		{
			name:    "the caller leaves with an Unknown error: one event, no retry",
			results: []error{errDAXUnknown, nil}, maxAttempts: 3, cancelAt: 1,
			wantCalls: 1, wantAttempts: "1", wantEvents: 1, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink := newTracing(t)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			fake := &fakeDAX{results: tt.results}
			if tt.cancelAt > 0 {
				fake.onCall = func(call int) {
					if call == tt.cancelAt {
						cancel()
					}
				}
			}

			fac := connection.New(
				connection.WithTracing(providers),
				connection.WithDAXDialer(func(*dax.Config) (connection.DAXBackend, error) { return fake, nil }),
			)
			require.NoError(t, fac.Set("accelerated", retrySpec(tt.maxAttempts)))
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = fac.Replace(map[string]connection.Spec{}) })

			client, err := fac.DAX(ctx, "accelerated")
			require.NoError(t, err)

			_, err = client.BatchGetItem(ctx, batchInput())

			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			assert.Equal(t, tt.wantCalls, fake.callCount())

			named := spansNamed(sink, "DynamoDB.BatchGetItem")
			require.Len(t, named, 1)
			assert.Equal(t, tt.wantAttempts, attributesOf(named[0])["dax.attempts"])
			assert.Equal(t, tt.wantStatus, named[0].Status().Code)
			assert.Len(t, named[0].Events(), tt.wantEvents)

			for _, event := range named[0].Events() {
				assert.Equal(t, "exception", event.Name)
			}
		})
	}
}

// A build that fails ends every call at once, with no call of the cluster, and the error names the build.
func TestDAXClient_BuildFailure(t *testing.T) {
	t.Parallel()

	fac := connection.New(connection.WithDAXDialer(func(*dax.Config) (connection.DAXBackend, error) {
		return nil, errBoom
	}))
	require.NoError(t, fac.Set("accelerated", retrySpec(3)))

	client, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	_, err = client.Query(t.Context(), &dynamodb.QueryInput{TableName: aws.String("tbl")})
	require.ErrorIs(t, err, errBoom)
	require.ErrorContains(t, err, "connection: DAX client: members unreachable")
	require.NoError(t, fac.Wait(t.Context()))
}

// The goroutine that builds a client is joined by Wait: after many build and close cycles none is left behind, and a
// build that ends after its client was closed closes the cluster it made.
func TestFactory_DAX_BuildsAreJoined(t *testing.T) {
	t.Parallel()

	var (
		mu   sync.Mutex
		made []*fakeDAX
		fac  = connection.New(connection.WithDAXDialer(func(*dax.Config) (connection.DAXBackend, error) {
			fake := &fakeDAX{}

			mu.Lock()

			made = append(made, fake)
			mu.Unlock()

			return fake, nil
		}))
	)

	for range 100 {
		require.NoError(t, fac.Set("accelerated", retrySpec(0)))

		_, err := fac.DAX(t.Context(), "accelerated")
		require.NoError(t, err)

		require.NoError(t, fac.Replace(map[string]connection.Spec{}))
		require.NoError(t, fac.Wait(t.Context()))
	}

	mu.Lock()
	defer mu.Unlock()

	require.Len(t, made, 100)

	for _, fake := range made {
		fake.mu.Lock()
		assert.Equal(t, 1, fake.closed, "every cluster is closed once")
		fake.mu.Unlock()
	}

	// a context that is already over proves the group is idle: Wait then returns nil only when no build is running
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, fac.Wait(ended))
}

// Wait gives up with its context while a build is still running, and says so; the build is joined later.
func TestFactory_Wait_BuildInProgress(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	fac := connection.New(connection.WithDAXDialer(func(*dax.Config) (connection.DAXBackend, error) {
		<-release

		return &fakeDAX{}, nil
	}))
	require.NoError(t, fac.Set("accelerated", retrySpec(0)))

	_, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	err = fac.Wait(ended)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "1 goroutine(s) still running")

	close(release)
	require.NoError(t, fac.Wait(t.Context()))
}
