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
// sets that serve (or keep serving) flags, by any key that tells one list from another, and frozen are those of them
// that keep the catalog they have.
func (st *stage) loadSegments(lists map[string][]string, frozen []*setState) {
	skipped := st.skippedNames(lists, frozen)

	for _, name := range slices.Sorted(maps.Keys(st.segs)) {
		held := st.segs[name]
		if !held.loaded || (held.built && maps.Equal(held.skipped, skipped[name])) {
			continue
		}

		st.putSeg(name, st.loadSegment(name, held, skipped[name]))

		if !slices.Contains(st.chSegs, name) {
			st.chSegs = append(st.chSegs, name)
		}
	}
}

// sourceLists adds the segmentSources of a flag set to the lists, each distinct list once.
func sourceLists(lists map[string][]string, spec *setSpec) {
	if len(spec.segSources) > 0 {
		lists[strings.Join(spec.segSources, "\x00")] = spec.segSources
	}
}

// skippedNames is, for each segments object, the names that it defines and that no list of sources takes from it. An
// object that no list names skips nothing. A frozen flag set also keeps the names that its catalog holds.
func (st *stage) skippedNames(lists map[string][]string, frozen []*setState) map[string]map[string]struct{} {
	kept := map[string]map[string]struct{}{}
	for _, sources := range lists {
		st.keepNames(kept, sources)
	}

	for _, set := range frozen {
		keepHeld(kept, set)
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

// keepNames adds to kept, for each loaded segments object of a list of sources, the names that the list takes from it.
func (st *stage) keepNames(kept map[string]map[string]struct{}, sources []string) {
	states := make([]*segState, len(sources))
	for idx, source := range sources {
		states[idx] = st.segs[source]
	}

	keepFirst(kept, sources, states)
}

// keepHeld adds to kept the names that the catalog of a frozen flag set took from each of its sources: the lookups of
// its segments stay on the shared bindings of the object, with the store settings of the definition, also when an
// earlier source starts to define the name.
func keepHeld(kept map[string]map[string]struct{}, set *setState) {
	keepFirst(kept, set.spec.segSources, set.segInputs)
}

// keepFirst adds to kept, for each source whose state is loaded, the names that no earlier one of the list defines.
func keepFirst(kept map[string]map[string]struct{}, sources []string, states []*segState) {
	taken := map[string]struct{}{}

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
func (st *stage) loadSegment(name string, held *segState, skipped map[string]struct{}) *segState {
	next := *held
	next.skipped, next.built, next.prior = skipped, true, nil

	// the load that this one replaces: of the same content when only the skipped names changed
	prior := held.prior
	if held.built {
		prior = held
	}

	doc := withoutNames(held.doc, skipped)
	next.sets = memberSets(doc, held.sets)
	next.binds = segmentruntime.NewCache(st.b.opts.Segments, doc, held.rejected, prevBinds(prior))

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

	check := segmentruntime.CheckDynamic(withoutConnections(held.doc, skipped), st.b.opts.SegmentStores)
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

// withoutConnections is the document in which the definitions of the names have no connection, so that they are not
// checked against one and the others keep their positions; the document itself when there is none.
func withoutConnections(doc *flagspec.SegmentsDocument, names map[string]struct{}) *flagspec.SegmentsDocument {
	if len(names) == 0 {
		return doc
	}

	out := *doc
	out.Segments = slices.Clone(doc.Segments)

	for i := range out.Segments {
		if _, named := names[out.Segments[i].Name]; named {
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
