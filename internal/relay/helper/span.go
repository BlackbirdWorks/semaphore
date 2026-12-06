package helper

import (
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// SpanFlagAttributes adds the request headers and the flag metadata keys that the operator chose for the flag to the
// span of its evaluation. It does nothing for a span that is not recording and for a flag set that has no such
// settings (the caller has already formatted nothing for the span).
func SpanFlagAttributes(
	span tracing.Span, flagset service.FlagSet, flagKey string, r *http.Request, metadata map[string]any,
) {
	if !span.IsRecording() {
		return
	}

	spans := flagset.Capabilities().Spans
	if spans == nil {
		return
	}

	spans.SpanAttributes(flagKey).Record(span, r.Header, metadata)
}

// SpanRequestHeaders adds the request headers that the bootstrap configuration chose to the span of a request that
// answers many flags: the entries of a flag do not apply there. It does nothing for a span that is not recording.
func SpanRequestHeaders(span tracing.Span, flagset service.FlagSet, r *http.Request) {
	if !span.IsRecording() {
		return
	}

	spans := flagset.Capabilities().Spans
	if spans == nil {
		return
	}

	spans.BaseSpanAttributes().RecordHeaders(span, r.Header)
}
