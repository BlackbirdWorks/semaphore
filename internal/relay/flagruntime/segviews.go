package flagruntime

import (
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
)

// SegmentViews returns the dynamic segment views of the flag sets of the runtime, in the order of the flag set names;
// a flag set that serves no dynamic segment has none.
func (r *Runtime) SegmentViews() []*segmentruntime.View {
	var out []*segmentruntime.View

	for _, name := range slices.Sorted(maps.Keys(r.FlagSets)) {
		set := r.FlagSets[name]
		if set.Segments == nil || set.Segments.View == nil {
			continue
		}

		out = append(out, set.Segments.View)
	}

	return out
}

// DynamicSegmentNames returns the sorted, distinct names of the dynamic segments that the flag sets of the runtime
// serve.
func (r *Runtime) DynamicSegmentNames() []string { return segmentruntime.Names(r.SegmentViews()) }

// SegmentConnections returns the names of the connections that the flag sets of the runtime use, sorted. A connection
// that an earlier generation bound and this one does not use is not in it.
func (r *Runtime) SegmentConnections() []string {
	return segmentruntime.ConnectionNames(r.SegmentViews())
}

// SegmentBindings reads the state of the bindings of the runtime. It calls no store.
func (r *Runtime) SegmentBindings() segmentruntime.BindingsStatus {
	return segmentruntime.Bindings(r.SegmentViews())
}
