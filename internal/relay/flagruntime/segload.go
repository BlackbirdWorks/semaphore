package flagruntime

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// What a segments object loads depends on the flag sets that list it: a definition that each of them skips, because an
// earlier source of theirs holds the name, is not loaded. It has no member set and no binding, so no store is told of
// it or asked about it. One state of the object is shared by all the flag sets, so a definition that any of them keeps
// is loaded. The objects are loaded after they were all read and before the flag sets are built: an object whose
// skipped names changed is loaded again and the flag sets that list it are rebuilt, as for a changed object. What it
// keeps loaded is taken over from the load that it replaces.

// loadSegments loads the segments objects for the flag sets of this build. lists are the segmentSources of the flag
// sets that are built from the current files, by any key that tells one list from another, and frozen are the flag
// sets that keep the catalog they have.
func (st *stage) loadSegments(lists map[string][]string, frozen []*setState) {
	skipped := st.skippedNames(lists, frozen)
	views := frozenViews(frozen)

	for _, name := range slices.Sorted(maps.Keys(st.segs)) {
		held := st.segs[name]
		if !held.loaded || (held.built && maps.Equal(held.skipped, skipped[name])) {
			continue
		}

		st.putSeg(name, st.loadSegment(name, held, skipped[name], views))

		if !slices.Contains(st.chSegs, name) {
			st.chSegs = append(st.chSegs, name)
		}
	}
}

// frozenViews are the dynamic segments that the frozen flag sets serve.
func frozenViews(frozen []*setState) []*segmentruntime.View {
	var views []*segmentruntime.View

	for _, set := range frozen {
		if set.fs != nil && set.fs.Segments != nil && set.fs.Segments.View != nil {
			views = append(views, set.fs.Segments.View)
		}
	}

	return views
}

// sourceLists adds the segmentSources of a flag set to the lists, each distinct list once.
func sourceLists(lists map[string][]string, spec *setSpec) {
	if len(spec.segSources) > 0 {
		lists[strings.Join(spec.segSources, "\x00")] = spec.segSources
	}
}

// skippedNames is, for each segments object, the names that it defines and that no flag set takes from it. An object
// that no flag set lists skips nothing. See keepFrozen for what a frozen flag set takes.
func (st *stage) skippedNames(lists map[string][]string, frozen []*setState) map[string]map[string]struct{} {
	kept := map[string]map[string]struct{}{}
	for _, sources := range lists {
		keepFirst(kept, sources, st.segStates(sources), map[string]struct{}{})
	}

	for _, set := range frozen {
		st.keepFrozen(kept, set)
	}

	out := map[string]map[string]struct{}{}

	for source, names := range kept {
		held := st.segs[source]
		if held == nil || !held.loaded {
			continue // a held source that is gone, or has no content now
		}

		for i := range held.doc.Segments {
			name := held.doc.Segments[i].Name
			if _, keeps := names[name]; keeps {
				continue
			}

			if out[source] == nil {
				out[source] = map[string]struct{}{}
			}

			out[source][name] = struct{}{}
		}
	}

	return out
}

// segStates are the states that the segments objects of a list of sources have in this build.
func (st *stage) segStates(sources []string) []*segState {
	states := make([]*segState, len(sources))
	for idx, source := range sources {
		states[idx] = st.segs[source]
	}

	return states
}

// keepFrozen adds to kept what a frozen flag set takes from the segments objects. A name that its catalog holds is
// taken from the source that the catalog has it from, and only when the held definition is dynamic: its lookups stay
// on the shared bindings of that object, with the store settings of the definition. A held static definition is
// answered from the members that the catalog has, so no object loads anything for that name. The other names of its
// sources are taken from the current files, as for any flag set.
func (st *stage) keepFrozen(kept map[string]map[string]struct{}, set *setState) {
	taken := map[string]struct{}{}

	for idx, source := range set.spec.segSources {
		held := set.segInputs[idx]
		if held == nil || !held.loaded {
			continue
		}

		for i := range held.doc.Segments {
			def := &held.doc.Segments[i]
			if _, earlier := taken[def.Name]; earlier {
				continue
			}

			taken[def.Name] = struct{}{}

			if def.Connection == "" {
				continue
			}

			if kept[source] == nil {
				kept[source] = map[string]struct{}{}
			}

			kept[source][def.Name] = struct{}{}
		}
	}

	keepFirst(kept, set.spec.segSources, st.segStates(set.spec.segSources), taken)
}

// keepFirst adds to kept, for each source whose state is loaded, the names that are not taken and that no earlier one
// of the list defines. It adds them to taken.
func keepFirst(
	kept map[string]map[string]struct{}, sources []string, states []*segState, taken map[string]struct{},
) {
	for idx, source := range sources {
		held := states[idx]
		if held == nil || !held.loaded {
			continue
		}

		if kept[source] == nil {
			kept[source] = map[string]struct{}{}
		}

		for i := range held.doc.Segments {
			name := held.doc.Segments[i].Name
			if _, earlier := taken[name]; !earlier {
				taken[name] = struct{}{}
				kept[source][name] = struct{}{}
			}
		}
	}
}

// loadSegment is the state with the definitions loaded that are not skipped: the member sets of the static ones and the
// bindings of the dynamic ones.
func (st *stage) loadSegment(
	name string, held *segState, skipped map[string]struct{}, frozen []*segmentruntime.View,
) *segState {
	next := *held
	next.skipped, next.built, next.prior = skipped, true, nil

	// the load that this one replaces: of the same content when only the skipped names changed
	prior := held.prior
	if held.built {
		prior = held
	}

	doc := withoutNames(held.doc, skipped)
	next.sets = memberSets(doc, held.sets)
	next.binds = segmentruntime.NewCache(st.b.opts.Segments, doc, held.rejected, prevBinds(prior), frozen)

	st.noteRejected(name, held, skipped)

	return &next
}

// noteRejected reports the dynamic definitions of the loaded ones that the connections cannot serve: once for a
// content, and again when a definition that was skipped is loaded and is one of them. The reason names each entry by
// its position in the object, the skipped ones counted.
func (st *stage) noteRejected(name string, held *segState, skipped map[string]struct{}) {
	if len(held.rejected) == 0 {
		return
	}

	check := segmentruntime.CheckDynamic(unchecked(held.written, skipped), st.b.opts.SegmentStores)
	untold := func(rejected string) bool {
		_, was := held.skipped[rejected]

		return !held.built || was
	}

	if !slices.ContainsFunc(check.Names, untold) {
		return
	}

	st.built.SegmentRejections = append(st.built.SegmentRejections, SegmentRejection{
		Object: name, Checksum: cmp.Or(held.checksum, held.attempted),
		Reason: "the dynamic definitions that the connections cannot serve are " +
			"rejected, the others are applied: " + strings.Join(check.Reasons, "; "),
		Definitions: len(check.Names),
	})
}

// withoutNames is the document without the definitions of the names, the document itself when there is none.
func withoutNames(doc *flagspec.SegmentsDocument, names map[string]struct{}) *flagspec.SegmentsDocument {
	if len(names) == 0 {
		return doc
	}

	out := *doc
	out.Segments = slices.DeleteFunc(slices.Clone(doc.Segments), func(def flagspec.SegmentDefinition) bool {
		_, named := names[def.Name]

		return named
	})

	return &out
}

// unchecked is the document as it was written, in which the definitions that are not loaded have no connection (the
// ones of the names, and a later one of a name that is defined again), so that they are not checked against one and
// every entry keeps its position in the file; the document itself when there is none.
func unchecked(doc *flagspec.SegmentsDocument, names map[string]struct{}) *flagspec.SegmentsDocument {
	out := *doc
	out.Segments = slices.Clone(doc.Segments)
	seen := make(map[string]struct{}, len(out.Segments))

	for i := range out.Segments {
		name := out.Segments[i].Name
		_, skipped := names[name]
		_, repeated := seen[name]
		seen[name] = struct{}{}

		if skipped || repeated {
			out.Segments[i].Connection = ""
		}
	}

	return &out
}

// memberSets builds the member sets of the static segments of a document. A set that the same content already has is
// kept: it is built once.
func memberSets(
	doc *flagspec.SegmentsDocument, have map[string]*segment.MemberSet,
) map[string]*segment.MemberSet {
	var sets map[string]*segment.MemberSet

	for i := range doc.Segments {
		def := &doc.Segments[i]
		if def.Connection != "" {
			continue
		}

		if sets == nil {
			sets = make(map[string]*segment.MemberSet)
		}

		set, ok := have[def.Name]
		if !ok {
			set = segment.NewMemberSet(def.Members)
		}

		sets[def.Name] = set
	}

	return sets
}
