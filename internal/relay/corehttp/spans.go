package corehttp

import (
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// spanTable is the span attributes of the flags of a flag set, resolved when its view was made and never changed
// after: the entries of the bootstrap with the ones that a flag adds.
type spanTable struct {
	// base is the set of the bootstrap alone.
	base *spanattr.Set
	// flags holds the flags that add entries of their own; any other flag has base.
	flags map[string]*spanattr.Set
}

// resolveSpans resolves the span attributes of the flags of a flag set. It returns nil when nothing is configured, in
// the bootstrap or in a flag, so that the view answers nil without a lookup.
func resolveSpans(
	set *flagruntime.FlagSet, base *spanattr.AttributeLists, refusals *spanattr.Refusals, baseSet *spanattr.Set,
) *spanTable {
	var flags map[string]*spanattr.Set

	for key, flag := range set.Flags {
		if flag.SpanAttributes.IsEmpty() {
			continue
		}

		if flags == nil {
			flags = map[string]*spanattr.Set{}
		}

		flags[key] = spanattr.Resolve(base, flag.SpanAttributes, refusals)
	}

	if baseSet == nil && flags == nil {
		return nil
	}

	return &spanTable{base: baseSet, flags: flags}
}

// SpanAttributes implements [service.SpanAttributer].
func (v *view) SpanAttributes(flagKey string) *spanattr.Set {
	table := v.spans.Load()
	if table == nil {
		return nil
	}

	if own, ok := table.flags[flagKey]; ok {
		return own
	}

	return table.base
}

// BaseSpanAttributes implements [service.SpanAttributer].
func (v *view) BaseSpanAttributes() *spanattr.Set {
	table := v.spans.Load()
	if table == nil {
		return nil
	}

	return table.base
}
