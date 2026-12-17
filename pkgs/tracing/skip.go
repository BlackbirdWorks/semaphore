package tracing

import (
	"context"
	"strings"
)

// suppressedKey is the context key of a request that starts no trace.
type suppressedKey struct{}

// Suppress returns a context that starts no span through [Providers.Start] and [Providers.StartSpan]: the request of
// a path that the operator asked not to trace has no server span, so a span started below it would be the root of a
// trace of its own.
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
