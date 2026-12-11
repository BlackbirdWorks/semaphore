package connection_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
)

var (
	errDAXUnknown = &smithy.GenericAPIError{Code: "Unknown", Message: "unknown error: EOF"}
	errDAXDenied  = &smithy.GenericAPIError{Code: "AccessDeniedException"}
)

// The library client cannot be faked, so the retry and its span are driven through [connection.RetryDAXRead], which
// the client calls for each read. What stays with the emulator rows: the library giving the code Unknown to a pooled
// connection that the cluster closed, and the wait for the build and the read lock around the call.
func TestRetryDAXRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantAttempts string // the attribute dax.attempts
		wantErr      error
		results      []error // the error of each call of the library; nil is a success
		retries      int
		usableFailAt int // the check (from 1) of the client that fails, zero for never
		cancelAt     int // the call after which the caller leaves, zero for never
		wantCalls    int // calls of the library
		wantEvents   int // exception events of the span: one per retried attempt, one for the final failure
		wantStatus   codes.Code
	}{
		{
			name: "Unknown then a success", results: []error{errDAXUnknown, nil}, retries: 2,
			wantCalls: 2, wantAttempts: "2", wantEvents: 1, wantStatus: codes.Unset,
		},
		{
			name: "Unknown on every attempt", retries: 2,
			results:   []error{errDAXUnknown, errDAXUnknown, errDAXUnknown, nil},
			wantCalls: 3, wantAttempts: "3", wantEvents: 3, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
		{
			name: "no retries configured", results: []error{errDAXUnknown, nil}, retries: 0,
			wantCalls: 1, wantAttempts: "1", wantEvents: 1, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
		{
			name: "another code is not retried", results: []error{errDAXDenied, nil}, retries: 2,
			wantCalls: 1, wantAttempts: "1", wantEvents: 1, wantStatus: codes.Error, wantErr: errDAXDenied,
		},
		{
			name: "the client closes between attempts", retries: 2, usableFailAt: 2,
			results:   []error{errDAXUnknown, nil},
			wantCalls: 1, wantAttempts: "1", wantEvents: 2, wantStatus: codes.Error, wantErr: connection.ErrDAXClosed,
		},
		{
			name:    "the caller leaves with an Unknown error: one event, no retry",
			results: []error{errDAXUnknown, nil}, retries: 2, cancelAt: 1,
			wantCalls: 1, wantAttempts: "1", wantEvents: 1, wantStatus: codes.Error, wantErr: errDAXUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink := newTracing(t)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			ctx, span := providers.Start(ctx, "test", "DynamoDB.BatchGetItem", trace.SpanKindClient)

			var calls, checks int

			usable := func() error {
				checks++
				if checks == tt.usableFailAt {
					return connection.ErrDAXClosed
				}

				return nil
			}

			err := connection.RetryDAXRead(ctx, span, "BatchGetItem", tt.retries, usable, func(context.Context) error {
				calls++
				if calls == tt.cancelAt {
					cancel()
				}

				return tt.results[calls-1]
			})
			span.End()

			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			assert.Equal(t, tt.wantCalls, calls)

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

// The retry looks at the code of the API error, through any wrapping.
func TestRetryDAXRead_WrappedError(t *testing.T) {
	t.Parallel()

	providers, _ := newTracing(t)
	ctx, span := providers.Start(t.Context(), "test", "DynamoDB.Query", trace.SpanKindClient)

	calls := 0
	wrapped := fmt.Errorf("context: %w", errDAXUnknown)

	err := connection.RetryDAXRead(ctx, span, "Query", 1, func() error { return nil }, func(context.Context) error {
		calls++

		return wrapped
	})
	span.End()

	require.ErrorIs(t, err, errDAXUnknown)
	assert.Equal(t, 2, calls)
}
