package segmentstore

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// traceUnreached gives a lookup that found no connection the client span that a call of a connected store has: one span
// for each call that was made, never for each retry of the dial, which has its own background span. It is named after
// the kind ("valkey lookup"), has the status Error and the class of the failure (refused, dns, tls, auth, timeout) and
// carries no address, user or password. It returns cause with the class attached, so the evaluation span says the same.
// With tracing off it adds no span; the class is a plain value and the wrapper one small allocation on a failure path.
func (c *connection) traceUnreached(ctx context.Context, cause error) error {
	_, span := c.owner.tracing.Start(ctx, tracing.ScopeName, c.kind+" lookup", trace.SpanKindClient)
	class := c.unreachedClass(ctx, cause)
	err := connectcheck.Wrap(cause, class)

	if !span.IsRecording() {
		span.End()

		return err
	}

	span.SetAttributes(attribute.String("db.system.name", c.kind), attribute.String("error.type", string(class)))
	span.SetStatus(codes.Error, string(class))
	span.End()

	return err
}

// unreachedClass is the class of the failure of the first dial when it ended, else timeout: the lookup waited its bound
// for a dial that has not ended.
func (c *connection) unreachedClass(ctx context.Context, cause error) connectcheck.Class {
	select {
	case <-c.check.done:
		if c.check.err != nil {
			return connectcheck.ClassOf(c.check.err)
		}
	default:
		last := c.check.lastDial()
		if last != nil {
			return connectcheck.ClassOf(last) // a dial that failed and is tried again
		}
	}

	if errors.Is(cause, context.Canceled) && ctx.Err() != nil &&
		!errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return connectcheck.ClassOther
	}

	return connectcheck.ClassTimeout
}
