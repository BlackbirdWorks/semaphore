package segmentruntime

import (
	"context"
	"errors"
	"os"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Fetch answers the lookups in one batch like [View.Contains]. When the relay exports traces the batch runs inside a
// span, a child of the span of the request that ctx carries.
func (v *View) Fetch(ctx context.Context, lookups []segment.Lookup) error {
	if !v.traced {
		return v.Contains(ctx, lookups)
	}

	ctx, span := v.tracing.StartSpan(ctx, spanName)
	defer span.End()

	err := v.Contains(ctx, lookups)
	describeSpan(span, v, lookups, err)

	return err
}

// spanName is the span around the batch of the memberships of an evaluation.
const spanName = "segmentLookups"

// describeSpan describes the span of a batch. The attributes are the connections (names of the bootstrap file) and
// counts, never a segment, an identifier or the text of an error. A batch that a deadline ended has the result "timeout"
// and the status description "timeout": the bound of the connection, the deadline of the call, the own timeout of the
// store client, or the deadline of the context of the caller (the label does not tell which of them it was).
func describeSpan(span tracing.Span, view *View, lookups []segment.Lookup, err error) {
	if !span.IsRecording() {
		return
	}

	unanswered := 0

	for i := range lookups {
		if lookups[i].State == segment.Unknown {
			unanswered++
		}
	}

	result := "answered"

	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		result = "timeout"

		span.SetStatus(codes.Error, "timeout")
	case err != nil:
		result = "failed"

		span.SetStatus(codes.Error, "segment lookups failed")
	case unanswered > 0:
		result = "unanswered"
	}

	span.SetAttributes(
		attribute.StringSlice("semaphore.segment.connections", view.Connections()),
		attribute.Int("semaphore.segment.lookups", len(lookups)),
		attribute.Int("semaphore.segment.unanswered", unanswered),
		attribute.String("semaphore.segment.result", result),
	)
}
