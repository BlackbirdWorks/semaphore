package flagruntime

import (
	"context"

	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// smallBatch is the most lookups of a batch that are found by a scan of the slice: a map of that many entries costs
// more to build than a scan of them to read.
const smallBatch = 8

// lookupKey identifies one membership question.
type lookupKey struct{ segment, id string }

// prefetched is the provider of one evaluation: the memberships that were fetched in one batch before the rules ran.
// A question that was not fetched (an attribute that the batch could not read) goes to the view, as a lookup does.
type prefetched struct {
	view *segmentruntime.View
	// index is the position of each lookup in fetched, nil for a small batch (it is scanned).
	index map[lookupKey]int
	// fetched are the lookups of the batch with their answers.
	fetched []segment.Lookup
}

// batch collects the memberships that the flags of an evaluation need.
type batch struct {
	view *segmentruntime.View
	// prepared is the context of the request, shared with the evaluations of its flags: read only.
	prepared *flagdef.PreparedContext
	seen     map[lookupKey]struct{}
	lookups  []segment.Lookup
}

// prefetches are the providers of the batches of an evaluation of many flags: one for each view that its flags use.
// A flag set of one source has one view, so it has one provider and no table.
type prefetches struct {
	single *prefetched
	byView map[*segmentruntime.View]*prefetched
}

// Contains implements [segment.Provider].
func (p *prefetched) Contains(ctx context.Context, lookups []segment.Lookup) error {
	var (
		miss []segment.Lookup
		idx  []int
	)

	for i := range lookups {
		pos, ok := p.find(lookups[i].Segment, lookups[i].ID)
		if ok {
			lookups[i].State = p.fetched[pos].State
			lookups[i].Absent = p.fetched[pos].Absent

			continue
		}

		miss = append(miss, lookups[i])
		idx = append(idx, i)
	}

	if len(miss) == 0 {
		return nil
	}

	// an error leaves the lookups Unknown, and the evaluation reports STORE_ERROR: it is not returned, for the engine
	// would write a line for every evaluation of an outage (the connection logs it once, the metrics count it)
	//nolint:errcheck // error leaves lookups Unknown (STORE_ERROR); store logs outage once
	_ = p.view.Contains(ctx, miss)

	for n, i := range idx {
		lookups[i].State = miss[n].State
		lookups[i].Absent = miss[n].Absent
	}

	return nil
}

// Capabilities implements [segment.Provider]: the answers of the batch are in memory.
func (*prefetched) Capabilities() segment.Capabilities {
	return segment.Capabilities{AnswersFromMemory: true}
}

// find returns the position of the question in the fetched lookups.
func (p *prefetched) find(segmentName, id string) (int, bool) {
	if p.index != nil {
		pos, ok := p.index[lookupKey{segmentName, id}]

		return pos, ok
	}

	for i := range p.fetched {
		if p.fetched[i].Segment == segmentName && p.fetched[i].ID == id {
			return i, true
		}
	}

	return 0, false
}

func (b *batch) add(terms []segment.Term) {
	for i := range terms {
		if !b.view.Serves(terms[i].Name) {
			continue
		}

		// the attributes are the ones the rules read, as prepared once for the request
		id, ok := attributeID(b.prepared, terms[i].Path)
		if !ok {
			continue
		}

		if b.has(terms[i].Name, id) {
			continue
		}

		b.lookups = append(b.lookups, segment.Lookup{Segment: terms[i].Name, ID: id})

		// a batch that grows past the small size is indexed from then on
		if b.seen == nil && len(b.lookups) > smallBatch {
			b.seen = make(map[lookupKey]struct{}, len(b.lookups))
			for _, held := range b.lookups {
				b.seen[lookupKey{held.Segment, held.ID}] = struct{}{}
			}
		} else if b.seen != nil {
			b.seen[lookupKey{terms[i].Name, id}] = struct{}{}
		}
	}
}

// has reports whether the batch already asks the question.
func (b *batch) has(segmentName, id string) bool {
	if b.seen != nil {
		_, dup := b.seen[lookupKey{segmentName, id}]

		return dup
	}

	for i := range b.lookups {
		if b.lookups[i].Segment == segmentName && b.lookups[i].ID == id {
			return true
		}
	}

	return false
}

// attributeID reads the identifier at the path of the attributes of the context; a typed object on the way is left to
// the lookup of the rule.
func attributeID(prepared *flagdef.PreparedContext, path []string) (string, bool) {
	current, ok := prepared.Attribute(path)
	if !ok {
		return "", false
	}

	return flagdef.SegmentID(current)
}

// provider asks the view for everything in one batch, bounded by the resolver, and returns the provider of the
// evaluation. A lookup the batch could not answer is Unknown: the status of the evaluation says STORE_ERROR.
func (b *batch) provider(ctx context.Context) *prefetched {
	if len(b.lookups) == 0 {
		return &prefetched{view: b.view}
	}

	// an error leaves the lookups Unknown, and so STORE_ERROR
	//nolint:errcheck // error leaves lookups Unknown (STORE_ERROR); store logs outage once
	_ = b.view.Fetch(ctx, b.lookups)

	got := &prefetched{view: b.view, fetched: b.lookups}

	if len(b.lookups) > smallBatch {
		got.index = make(map[lookupKey]int, len(b.lookups))
		for i := range b.lookups {
			got.index[lookupKey{b.lookups[i].Segment, b.lookups[i].ID}] = i
		}
	}

	return got
}

// servedView is the view that serves the dynamic segments of a flag, nil for a flag that uses none. A flag of the
// merged public flag set has the view of the flag set it comes from.
func (f *FlagSet) servedView(key string) *segmentruntime.View {
	if f == nil {
		return nil
	}

	_, view := f.servedTerms(key)

	return view
}

// servedTerms is the terms of the flag that the view serves and the view, both nil for a flag that uses none: the one
// lookup of the flag in the table of terms.
func (f *FlagSet) servedTerms(key string) ([]segment.Term, *segmentruntime.View) {
	if f == nil {
		return nil, nil
	}

	terms, ok := f.dynTerms[key]
	if !ok {
		return nil, nil
	}

	return terms, f.viewOf(key)
}

// viewOf is the view that serves the dynamic segments of the flag.
func (f *FlagSet) viewOf(key string) *segmentruntime.View {
	if f.flagViews != nil {
		return f.flagViews[key]
	}

	if f.Segments == nil {
		return nil
	}

	return f.Segments.View
}

// of returns the provider for a flag served by the view, nil for none.
func (p prefetches) of(view *segmentruntime.View) *prefetched {
	if view == nil {
		return nil
	}

	if p.byView != nil {
		return p.byView[view]
	}

	return p.single
}

// prefetchFlag returns the provider of the evaluation of one flag; nil for a flag that uses no served dynamic segment.
func (f *FlagSet) prefetchFlag(
	ctx context.Context,
	prepared *flagdef.PreparedContext,
	key string,
) *prefetched {
	terms, view := f.servedTerms(key)
	if view == nil {
		return nil
	}

	b := batch{view: view, prepared: prepared}
	b.add(terms)

	return b.provider(ctx)
}

// prefetchFlags is prefetchFlag for the flags of an evaluation of many: one batch for all of them, one for each view
// when the flags come from several flag sets. No keys means every flag of the set.
func (f *FlagSet) prefetchFlags(
	ctx context.Context,
	prepared *flagdef.PreparedContext,
	keys []string,
) prefetches {
	if f == nil || len(f.dynTerms) == 0 {
		return prefetches{}
	}

	if f.flagViews != nil {
		return f.prefetchMerged(ctx, prepared, keys)
	}

	if f.Segments == nil || f.Segments.View == nil {
		return prefetches{}
	}

	b := batch{view: f.Segments.View, prepared: prepared}

	if len(keys) == 0 {
		for _, terms := range f.dynTerms {
			b.add(terms)
		}
	} else {
		for _, key := range keys {
			b.add(f.dynTerms[key])
		}
	}

	return prefetches{single: b.provider(ctx)}
}

// prefetchMerged is prefetchFlags for the merged public flag set: the flags are grouped by the view of their flag set.
func (f *FlagSet) prefetchMerged(
	ctx context.Context, prepared *flagdef.PreparedContext, keys []string,
) prefetches {
	batches := map[*segmentruntime.View]*batch{}

	add := func(key string) {
		view := f.flagViews[key]
		if view == nil {
			return
		}

		b := batches[view]
		if b == nil {
			b = &batch{view: view, prepared: prepared}
			batches[view] = b
		}

		b.add(f.dynTerms[key])
	}

	if len(keys) == 0 {
		for key := range f.dynTerms {
			add(key)
		}
	} else {
		for _, key := range keys {
			add(key)
		}
	}

	// the batches of the views are one evaluation: the span of the evaluation tells the counts of all of them
	if len(batches) > 1 && trace.SpanFromContext(ctx).IsRecording() {
		ctx = resolver.WithTally(ctx, &resolver.Tally{})
	}

	out := prefetches{byView: make(map[*segmentruntime.View]*prefetched, len(batches))}
	for view, b := range batches {
		out.byView[view] = b.provider(ctx)
	}

	return out
}
