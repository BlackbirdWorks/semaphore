package segmentruntime

import (
	"context"
	"errors"
	"os"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// spanName is the span around the batch of the memberships of an evaluation.
const spanName = "segmentLookups"

// Fetch answers the lookups in one batch like [View.Contains]. When the relay exports traces the batch runs inside a
// span, a child of the span of the request that ctx carries.
func (v *View) Fetch(ctx context.Context, lookups []segment.Lookup) error {
	if !v.traced {
		return v.Contains(ctx, lookups)
	}

	// the evaluation (or the bulk evaluation) is the span that tells whether the store was asked
	evaluation := trace.SpanFromContext(ctx)

	ctx, span := v.tracing.Tracer().Start(ctx, spanName)
	defer span.End()

	// a tally the caller put in ctx adds up the batches of several views: the evaluation then tells the total
	tally := resolver.TallyFromContext(ctx)
	if tally == nil {
		tally = &resolver.Tally{}
	}

	callCtx := resolver.WithTally(ctx, tally)

	// the note of the refusals is only for the span: a span that records nothing costs none
	var note *resolver.RefusalNote

	if span.IsRecording() {
		note = &resolver.RefusalNote{}
		callCtx = resolver.WithRefusalNote(callCtx, note)
	}

	err := v.Contains(callCtx, lookups)
	describeSpan(span, v, lookups, err)

	if note != nil {
		describeRefusal(span, note)
		describeLimit(span, note)
	}

	describeStore(evaluation, tally.Counts(), err)

	return err
}

// describeSpan describes the span of a batch. The attributes are the connections (names of the bootstrap file) and
// counts, never a segment, an identifier or the text of an error. A batch that a deadline ended has the result
// "timeout" and the status description "timeout": the bound of the connection, the deadline of the call, the own
// timeout of the store client, or the deadline of the context of the caller (the label does not tell which one).
func describeSpan(span trace.Span, view *View, lookups []segment.Lookup, err error) {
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

// describeLimit marks the span of a batch of which the concurrency cap of a connection refused lookups: the cap and
// the connection. The description of a breaker that refused too is kept.
func describeLimit(span trace.Span, note *resolver.RefusalNote) {
	connection, limit, capped := note.Limit()
	if !capped {
		return
	}

	if _, open := note.Refusal(); !open {
		span.SetStatus(codes.Error, "segment lookup concurrency limit")
	}

	span.SetAttributes(
		attribute.Int("semaphore.segment.concurrency.limit", limit),
		attribute.String("semaphore.segment.concurrency.connection", connection),
	)
}

// describeRefusal marks the span of a batch of which a breaker refused lookups: the state of the breaker, what made
// it open and the consecutive failed calls.
func describeRefusal(span trace.Span, note *resolver.RefusalNote) {
	refusal, refused := note.Refusal()
	if !refused {
		return
	}

	span.SetStatus(codes.Error, "segment breaker open")
	span.SetAttributes(
		attribute.String("semaphore.segment.breaker.state", strings.ReplaceAll(refusal.State.String(), "-", "_")),
		attribute.String("semaphore.segment.breaker.cause", refusal.Cause()),
		attribute.Int("semaphore.segment.breaker.consecutive_failures", refusal.Failures),
	)
}

// describeStore tells on the span of the evaluation whether the store was asked: the lookups answered from the cache,
// asked of the store, joined to a call that was open already, and the calls to the store that the evaluation started.
// No call means no client span of the store below it. A call that failed has the class of its error.
func describeStore(evaluation trace.Span, counts resolver.TallyCounts, err error) {
	if !evaluation.IsRecording() {
		return
	}

	evaluation.SetAttributes(
		attribute.Int("semaphore.segment.cache_hits", counts.Hits),
		attribute.Int("semaphore.segment.store_lookups", counts.Misses),
		attribute.Int("semaphore.segment.coalesced", counts.Coalesced),
		attribute.Int("semaphore.segment.store_calls", counts.StoreCalls),
	)

	if err != nil {
		evaluation.SetAttributes(attribute.String("semaphore.segment.error_class", string(connectcheck.ClassOf(err))))
	}
}
