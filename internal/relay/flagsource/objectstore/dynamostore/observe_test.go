package dynamostore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

// The operations of the client spans.
const (
	opQuery = "Query"
	opBatch = "BatchGetItem"
)

const marker = "planted-flag-content-9c1d"

// everyText is every name, key, value and description of a span, as one text.
func everyText(span *tracetest.SpanStub) string {
	var out strings.Builder

	_, _ = out.WriteString(span.Name + "\n" + span.Status.Description + "\n")

	for _, attr := range span.Attributes {
		_, _ = out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
	}

	for _, event := range span.Events {
		_, _ = out.WriteString(event.Name + "\n")

		for _, attr := range event.Attributes {
			_, _ = out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
		}
	}

	return out.String()
}

func TestStore_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure     *dynamofake.Failure
		name        string
		wantCalls   []string
		wantErrSpan bool
	}{
		{name: "a first read is a Query", wantCalls: []string{opQuery}},
		{
			name:        "a refused read",
			failure:     &dynamofake.Failure{Status: 400, Code: "AccessDeniedException", Message: "not allowed"},
			wantCalls:   []string{opQuery},
			wantErrSpan: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exporter := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))

			srv := dynamofake.New(t)
			srv.CreateTable(deltaTable, singleTable())
			require.NoError(t, srv.Put(deltaTable, flagItem("flags", "a", marker, at(1000), 1)))

			if tt.failure != nil {
				srv.Fail(*tt.failure)
			}

			store := storeOn(t, tracedFactory(t, srv.URL(), tracing.New(provider, nil, nil)))

			assert.Equal(t, tt.wantErrSpan, getFlags(store) != nil)
			assert.Equal(t, tt.wantCalls, callSpans(t, exporter))
		})
	}
}

// A later read is a Query on the index and a BatchGetItem: one client span each, with no table, key, account or flag
// content in what a span says.
func TestStore_Tracing_Delta(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))

	srv := dynamofake.New(t)
	srv.CreateTable(deltaTable, singleTable())
	require.NoError(t, srv.Put(deltaTable, flagItem("flags", "a", marker, at(1000), 1)))

	store := storeOn(t, tracedFactory(t, srv.URL(), tracing.New(provider, nil, nil)))
	require.NoError(t, getFlags(store))
	exporter.Reset()

	require.NoError(t, srv.Put(deltaTable, flagItem("flags", "a", marker+"2", at(2000), 2)))
	require.NoError(t, getFlags(store))

	assert.Equal(t, []string{opQuery, opBatch}, callSpans(t, exporter))
}

// callSpans is the operation of each client span, in order, after a check that no span says more than that.
func callSpans(t *testing.T, exporter *tracetest.InMemoryExporter) []string {
	t.Helper()

	spans := exporter.GetSpans()
	require.NotEmpty(t, spans, "the SDK records a client span for the call")

	var calls []string

	for i := range spans {
		text := everyText(&spans[i])

		for _, secret := range []string{marker, accessKey(), secretKey(), deltaKey, deltaTable, "v1#flags", "arn:"} {
			assert.NotContains(t, text, secret)
		}

		for _, op := range []string{opBatch, opQuery} {
			if strings.Contains(spans[i].Name, op) {
				calls = append(calls, op)
			}
		}
	}

	return calls
}
