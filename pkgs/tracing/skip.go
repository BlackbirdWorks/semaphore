package tracing

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"
	"go.opentelemetry.io/otel/trace/noop"
)

// suppressedKey is the context key of a request that starts no trace.
type suppressedKey struct{}

// Suppress returns a context that starts no recording span, whoever starts it: the request of a path that the operator
// asked not to trace has no server span, so a span started below it would be the root of a trace of its own. The
// providers of the relay ([New], [Wrap]) answer a span of a suppressed context with a span that does not record and
// exports nothing, so every instrumentation of a client that takes the provider (go-redis, valkey-go, the AWS SDK,
// the HTTP transport, pgx) follows without knowing the mark, whatever sampler the provider has.
func Suppress(ctx context.Context) context.Context {
	return context.WithValue(ctx, suppressedKey{}, true)
}

// Suppressed reports whether ctx belongs to a request that starts no trace, see [Suppress].
func Suppressed(ctx context.Context) bool {
	_, ok := ctx.Value(suppressedKey{}).(bool)

	return ok
}

// PathSet matches request paths against a list of entries: an exact path, or a prefix when the entry ends in `*`.
// It is built once; a match builds nothing. The zero value matches nothing.
type PathSet struct {
	exact    map[string]struct{}
	prefixes []string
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

// Wrap returns a tracer provider that starts the spans of tp, except below a [Suppress]ed context: there it starts
// spans that do not record and are never exported, with the span context of the parent (none when the request has no
// trace, so an outgoing call carries no traceparent of the request). It decides before the sampler does, so a sampler
// that ignores the parent (always_on, a ratio) cannot keep a span of a request that was skipped.
func Wrap(tp trace.TracerProvider) trace.TracerProvider {
	if tp == nil {
		return nil
	}

	if _, again := tp.(suppressingProvider); again {
		return tp
	}

	return suppressingProvider{inner: tp}
}

type suppressingProvider struct {
	embedded.TracerProvider

	inner trace.TracerProvider
}

func (p suppressingProvider) Tracer(name string, opts ...trace.TracerOption) trace.Tracer {
	return suppressingTracer{inner: p.inner.Tracer(name, opts...)}
}

type suppressingTracer struct {
	embedded.Tracer

	inner trace.Tracer
}

func (t suppressingTracer) Start(
	ctx context.Context, name string, opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	if Suppressed(ctx) {
		return noop.Tracer{}.Start(ctx, name, opts...)
	}

	return t.inner.Start(ctx, name, opts...)
}
