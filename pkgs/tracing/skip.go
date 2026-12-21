package tracing

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// suppressedKey is the context key of a request that starts no trace.
type suppressedKey struct{}

// PathSet matches request paths against a list of entries: an exact path, or a prefix when the entry ends in `*`.
// It is built once; a match builds nothing. The zero value matches nothing.
type PathSet struct {
	exact    map[string]struct{}
	prefixes []string
}

// spanKey identifies a span: its trace and its own id.
type spanKey struct {
	trace trace.TraceID
	span  trace.SpanID
}

// SuppressFilter is the span processor that sits in front of the exporting one: a span that was started below a
// [Suppress]ed context is not handed on, so it is never exported. It decides on the context of the parent, before and
// without any sampler, so a sampler that ignores the parent (always_on, a ratio) cannot keep a span of a request whose
// path skips tracing, and every instrumentation of a client that takes the tracer provider (go-redis, valkey-go, the
// AWS SDK, pgx, the HTTP transport, a plain tracer) follows without knowing the mark.
//
// The decision is kept in the filter, not on the span: an attribute would be discarded by the attribute limits of the
// provider (OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT=0), and would show on an exported span. The filter holds the ids of the
// suppressed spans that have started and not ended; OnEnd removes each one, and the SDK ends every span once, so the
// set holds the suppressed spans in flight and no more (a span that never ends is held by its caller as well).
//
// The set is empty almost always, so the filter counts its members in an atomic and takes the lock only when the count
// is not zero, or when the context of the span is marked: a relay without suppressed requests starts and ends its spans
// with no lock. The guarantee is the one of a lock around the whole set: a span that is started after OnStart of a
// suppressed span has returned, on any goroutine, finds that span in the set if it is its parent, and a span whose
// parent has ended finds nothing. The count is raised under the lock before OnStart of the suppressed span returns,
// and lowered under the lock after its OnEnd removed the id, so a count of zero read by a span that comes after
// means that its parent is not in the set.
type SuppressFilter struct {
	suppressed map[spanKey]struct{}
	inner      sdktrace.SpanProcessor
	inFlight   atomic.Int64
	mu         sync.Mutex
}

// Suppress returns a context whose spans are never exported, whoever starts them: the request of a path that the
// operator asked not to trace has no server span, so a span started below it would be the root of a trace of its
// own. The provider of the relay has a [SuppressFilter] in front of its exporting processor, which exports no span
// of a suppressed context, whatever sampler the provider has.
func Suppress(ctx context.Context) context.Context {
	return context.WithValue(ctx, suppressedKey{}, true)
}

// Suppressed reports whether ctx belongs to a request that starts no trace, see [Suppress].
func Suppressed(ctx context.Context) bool {
	_, ok := ctx.Value(suppressedKey{}).(bool)

	return ok
}

// NewPathSet returns the set of the entries: "/" matches only "/", "/internal/*" matches every path that starts with
// "/internal/". An entry that ends in `*` and has nothing before it matches every path.
func NewPathSet(entries []string) PathSet {
	var set PathSet

	for _, entry := range entries {
		if prefix, ok := strings.CutSuffix(entry, "*"); ok {
			set.prefixes = append(set.prefixes, prefix)

			continue
		}

		if set.exact == nil {
			set.exact = make(map[string]struct{}, len(entries))
		}

		set.exact[entry] = struct{}{}
	}

	return set
}

// Empty reports that the set matches nothing.
func (s *PathSet) Empty() bool { return len(s.exact) == 0 && len(s.prefixes) == 0 }

// Match reports whether path is in the set.
func (s *PathSet) Match(path string) bool {
	if _, ok := s.exact[path]; ok {
		return true
	}

	for _, prefix := range s.prefixes {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}

	return false
}

// NewSuppressFilter returns the filter in front of inner.
func NewSuppressFilter(inner sdktrace.SpanProcessor) *SuppressFilter {
	return &SuppressFilter{inner: inner, suppressed: make(map[spanKey]struct{})}
}

func keyOf(sc trace.SpanContext) spanKey { return spanKey{trace: sc.TraceID(), span: sc.SpanID()} }

// OnStart notes the span of a suppressed context, or of a context that holds a suppressed span that is still in
// flight, and hands the others on.
func (f *SuppressFilter) OnStart(parent context.Context, span sdktrace.ReadWriteSpan) {
	if f.inFlight.Load() == 0 && !Suppressed(parent) {
		f.inner.OnStart(parent, span)

		return
	}

	f.mu.Lock()

	_, parentSuppressed := f.suppressed[keyOf(trace.SpanFromContext(parent).SpanContext())]
	if parentSuppressed || Suppressed(parent) {
		key := keyOf(span.SpanContext())
		if _, held := f.suppressed[key]; !held {
			f.suppressed[key] = struct{}{}
			f.inFlight.Add(1)
		}

		f.mu.Unlock()

		return
	}

	f.mu.Unlock()

	f.inner.OnStart(parent, span)
}

// OnEnd drops a span that OnStart noted and hands the others on.
func (f *SuppressFilter) OnEnd(span sdktrace.ReadOnlySpan) {
	if f.inFlight.Load() == 0 {
		f.inner.OnEnd(span)

		return
	}

	key := keyOf(span.SpanContext())

	f.mu.Lock()

	_, dropped := f.suppressed[key]
	if dropped {
		delete(f.suppressed, key)
		f.inFlight.Add(-1)
	}

	f.mu.Unlock()

	if dropped {
		return
	}

	f.inner.OnEnd(span)
}

// Shutdown shuts the processor behind the filter down.
func (f *SuppressFilter) Shutdown(ctx context.Context) error {
	err := f.inner.Shutdown(ctx)
	if err != nil {
		return fmt.Errorf("shut the span processor down: %w", err)
	}

	return nil
}

// ForceFlush flushes the processor behind the filter.
func (f *SuppressFilter) ForceFlush(ctx context.Context) error {
	err := f.inner.ForceFlush(ctx)
	if err != nil {
		return fmt.Errorf("flush the span processor: %w", err)
	}

	return nil
}
