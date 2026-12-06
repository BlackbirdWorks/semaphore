package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

const (
	spanClientAttr   = "http.request.header.x-client-name"
	spanClientHeader = "X-Client-Name"
)

const refusingBootstrap = `observability:
  tracing:
    spanAttributes:
      requestHeaders: [x-tenant-id]
      refusedHeaders: [X-CLIENT-NAME]
`

// attrSink is a span that keeps the attributes it is given.
type attrSink struct{ attrs []attribute.KeyValue }

func (s *attrSink) SetAttributes(kv ...attribute.KeyValue) { s.attrs = append(s.attrs, kv...) }

// A header that the operator refuses in the bootstrap is refused in a flag as well: that flag is rejected, the others
// are served, and the header is never on a span.
func TestSpanAttributes_OperatorRefusedHeaderInAFlag(t *testing.T) {
	t.Parallel()

	rig, sink := spanRig(t, refusingBootstrap)

	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"tagged", plainBody,
		headersOf("rejected", spanClientHeader, spanWeb))
	assert.Equal(t, http.StatusNotFound, code, "the flag that asks for a refused header is rejected")

	code, _, _ = do(t, http.MethodPost, rig.url+pathOFREPOne+spanPlain, plainBody,
		headersOf("acme", spanClientHeader, spanWeb))
	require.Equal(t, http.StatusOK, code, "the other flags are served")

	attrs := spanOf(t, sink, "flagEvaluation", "acme")
	assert.NotContains(t, attrs, spanClientAttr)
	assert.Contains(t, attrs, spanTenantAttr)

	for _, span := range sink.Ended() {
		for _, kv := range span.Attributes() {
			assert.NotEqual(t, spanClientAttr, string(kv.Key), "the refused header is on no span")
		}
	}
}

// A flag that was valid under a looser list never puts a header on a span once the list refuses it: the sets are
// resolved again with the new refusals, without the flag being read again.
func TestSpanAttributes_RefusalsAppliedToAcceptedFlags(t *testing.T) {
	t.Parallel()

	rig, _ := spanRig(t, spanBootstrap)
	adapter := corehttp.NewAdapter(rig.core)
	base := &spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id"}}

	adapter.SpanAttributesWith(base, nil)

	flagSet, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	record := func() []attribute.KeyValue {
		got := &attrSink{}
		flagSet.Capabilities().Spans.SpanAttributes("tagged").Record(
			got, http.Header{spanClientHeader: {spanWeb}, "X-Tenant-Id": {"acme"}}, nil)

		return got.attrs
	}

	loose := record()
	require.Len(t, loose, 2)

	adapter.SpanAttributesWith(base, spanattr.NewRefusals([]string{"x-client-name"}))

	strict := record()
	require.Len(t, strict, 1)
	assert.Equal(t, spanTenantAttr, string(strict[0].Key))
}
