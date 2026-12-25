package flagruntime

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// inputSummary is what a flag set learns from its sources.
type inputSummary struct {
	last     *objState
	problems []Problem
	rejected int
	loaded   int
	degraded bool
}

// mergedFlags is the flag table of a flag set: the flags, the segments they use, their encoded variation values and
// the content hash.
type mergedFlags struct {
	flags map[string]*flagdef.InternalFlag
	refs  map[string][]string
	wide  map[string]string
	enc   encodings
	hash  uint64
}

// addSegmentUsers adds to affected the flag sets that list a changed segments object as a source or whose captured
// snapshot segment holds another member set than before.
func (st *stage) addSegmentUsers(affected map[string]struct{}) {
	for _, setName := range st.prev.snapSets {
		held := st.prev.sets[setName]
		if held != nil && !held.frozen && held.fs != nil && held.fs.Segments.snapshotsMoved() {
			affected[setName] = struct{}{}
		}
	}

	if len(st.chSegs) == 0 {
		return
	}

	for setName, held := range st.prev.sets {
		if held.frozen || held.fs == nil {
			continue
		}

		for _, source := range held.spec.segSources {
			if slices.Contains(st.chSegs, source) {
				affected[setName] = struct{}{}

				break
			}
		}
	}
}

// incrementalPass handles a generation that changed flags objects only: the documents and the set of object
// names are the same, so the entries, keys and sources are the same. Only the flag sets that list a changed
// object are rebuilt.
func (st *stage) incrementalPass(ctx context.Context) (*state, error) {
	next := *st.prev
	next.objects, next.docs, next.segs = st.objects, st.docs, st.segs
	next.objStatus = st.objectStatus()

	affected := map[string]struct{}{}

	for _, name := range st.chFlags {
		for _, set := range st.prev.rev[name] {
			affected[set] = struct{}{}
		}
	}

	// an object that skips other names than before is loaded again and counts as changed
	if len(st.chSegs) > 0 {
		st.loadSegments(heldLists(st.prev.sets), frozenSets(st.prev.sets))
		next.segs = st.segs
	}

	// a segments object that changed (same names, other members): the flag sets that list it as a source
	// (a set whose entry is invalid, frozen or placeholder, stays as it is: it is built only when every one of its
	// sources resolves, and what resolves is decided by the documents, which an incremental pass does not change)
	st.addSegmentUsers(affected)

	if len(affected) == 0 {
		return &next, nil
	}

	next.sets = maps.Clone(st.prev.sets)
	next.flagSets = maps.Clone(st.prev.flagSets)
	next.setStatus = maps.Clone(st.prev.setStatus)
	next.byKey = maps.Clone(st.prev.byKey)

	names := slices.Sorted(maps.Keys(affected))
	for idx, name := range names {
		if idx%checkEvery == 0 && ctx.Err() != nil {
			return nil, fmt.Errorf("build: %w", ctx.Err())
		}

		old := st.prev.sets[name]
		set := st.rebuiltSet(old)
		next.sets[name] = set
		next.flagSets[name] = set.fs
		next.setStatus[name] = set.status

		for _, key := range set.spec.keys {
			next.byKey[key] = set.fs
		}

		st.built.Rebuilt = append(st.built.Rebuilt, Rebuilt{Name: name, Old: old.fs, New: set.fs})
	}

	if len(st.chSegs) > 0 {
		next.snapSets = collectSnapSets(next.sets)
	}

	return &next, nil
}

// frozenSets are the flag sets that keep the catalog they have.
func frozenSets(sets map[string]*setState) []*setState {
	var frozen []*setState

	for _, held := range sets {
		if held.frozen {
			frozen = append(frozen, held)
		}
	}

	return frozen
}

// heldLists are the segmentSources of the flag sets that follow the current files: a placeholder serves no flags, so
// it loads nothing, and a frozen one keeps its catalog (see frozenSets).
func heldLists(sets map[string]*setState) map[string][]string {
	lists := map[string][]string{}

	for _, held := range sets {
		if !held.placeholder && !held.frozen {
			sourceLists(lists, held.spec)
		}
	}

	return lists
}

// collectSnapSets returns the names of non-frozen, non-placeholder flag sets that hold captured snapshot members.
func collectSnapSets(sets map[string]*setState) []string {
	var snapSets []string

	for setName, held := range sets {
		if held.frozen || held.placeholder || held.fs == nil || held.fs.Segments == nil {
			continue
		}

		if len(held.fs.Segments.snaps) > 0 {
			snapSets = append(snapSets, setName)
		}
	}

	return snapSets
}

// rebuiltSet is the flag set that replaces a running one in an incremental pass: a placeholder stays a placeholder (it
// only follows its segments objects), any other is built again.
func (st *stage) rebuiltSet(old *setState) *setState {
	if old.placeholder {
		return st.placeholderSet(old.spec, old.notes)
	}

	return st.buildSet(old.spec, old.notes)
}

// summarize resolves the sources of a definition against the objects of the stage.
func (st *stage) summarize(spec *setSpec, notes []Problem) (*inputSummary, []*objState) {
	inputs := make([]*objState, len(spec.sources))
	sum := &inputSummary{problems: slices.Clone(notes), degraded: len(notes) > 0}

	for idx, source := range spec.sources {
		held := st.objects[source]
		inputs[idx] = held

		if held == nil {
			sum.problems = append(sum.problems, Problem{
				Code: flagspec.CodeUnresolvedSource, Subject: source,
				Reason: "the source is not an object of kind flags in the content",
			})
			sum.degraded = true

			continue
		}

		sum.rejected += len(held.rejected)

		if held.state != ObjectOK {
			sum.degraded = true
			sum.problems = append(sum.problems, Problem{Code: CodeSourceDegraded, Subject: source, Reason: held.reason})
		}

		if held.loaded {
			sum.loaded++
			sum.last = held
		}
	}

	return sum, inputs
}

// mergeFlags builds the flag table of a flag set and its content hash. A flag set with one source shares the
// map of the source. The hash combines the effective flags (key and content of each), so it does not depend on
// the order of the sources, on checksums, on formats or on history.
func mergeFlags(sum *inputSummary, inputs []*objState) mergedFlags {
	switch sum.loaded {
	case 0:
		return mergedFlags{}
	case 1:
		return mergedFlags{
			flags: sum.last.flags, refs: sum.last.refs, wide: sum.last.wide, enc: sum.last.enc, hash: sum.last.content,
		}
	}

	total := 0

	for _, held := range inputs {
		if held != nil {
			total += len(held.flags)
		}
	}

	flags := make(map[string]*flagdef.InternalFlag, total)
	hashes := make(map[string]uint64, total)
	refs := map[string][]string{}
	enc := encodings{}

	var wide map[string]string

	for _, held := range inputs {
		if held == nil {
			continue
		}

		maps.Copy(flags, held.flags) // a later source wins on a duplicate flag key
		maps.Copy(hashes, held.hashes)

		for key := range held.flags {
			delete(refs, key) // the winning flag is the one whose segments count
			delete(enc, key)
		}

		if len(wide) > 0 {
			for key := range held.flags {
				delete(wide, key) // the winning flag is the one whose wide-number refusal counts
			}
		}

		maps.Copy(refs, held.refs)
		maps.Copy(enc, held.enc)

		if len(held.wide) > 0 {
			if wide == nil {
				wide = make(map[string]string, len(held.wide))
			}

			maps.Copy(wide, held.wide)
		}
	}

	return mergedFlags{flags: flags, refs: refs, wide: wide, enc: enc, hash: tableHash(hashes)}
}

// buildSet builds a flag set from its definition and the objects of the stage.
func (st *stage) buildSet(spec *setSpec, notes []Problem) *setState {
	sum, inputs := st.summarize(spec, notes)
	merged := mergeFlags(sum, inputs)
	flags, refs, hash := merged.flags, merged.refs, merged.hash
	segInputs, segments, segProblems := st.setSegments(spec)
	sigs := flagSignatures(refs, segments)
	hash += sigsHash(sigs)

	phase := StateServing

	switch {
	case len(spec.sources) > 0 && sum.loaded == 0:
		phase = StatePending
	case sum.degraded || sum.rejected > 0:
		phase = StateDegraded
	}

	if len(segProblems) > 0 {
		sum.problems = append(sum.problems, segProblems...)
		phase = StateDegraded
	}

	inProcess := !st.b.opts.DisableInProcess
	uses, pendingInline := flagUses(refs, merged.wide, segments, len(spec.declKeys) == 0, inProcess)

	var limits InlineLimits
	if inProcess {
		limits = st.inlineLimits()
	}

	fset := &FlagSet{
		Flags:            flags,
		Name:             spec.name,
		State:            phase,
		Hash:             hash,
		APIKeys:          len(spec.keys),
		Rejected:         sum.rejected,
		ModifiedAt:       st.dateOf(spec),
		Segments:         segments,
		flagSigs:         sigs,
		uses:             uses,
		inlineLimits:     limits,
		hasPendingInline: pendingInline,
		enc:              merged.enc,
	}
	fset.dynTerms = dynamicTerms(st.b.svc, flags, fset.uses, segments)

	return &setState{
		spec: spec, fs: fset, inputs: inputs, segInputs: segInputs, notes: notes,
		status: &FlagSetStatus{
			Name: spec.name, State: phase, Sources: spec.sources, Problems: sum.problems, Flags: len(flags),
			Doc:     spec.doc,
			APIKeys: len(spec.keys), Rejected: sum.rejected, Segments: withUnresolved(segments.counts(), fset.uses),
		},
	}
}

// frozenSet keeps the flags a flag set had when its entry became invalid: the sources are not read again, so a
// partial list of sources is never served.
func frozenSet(old *setState, spec *setSpec, notes []Problem, now time.Time) *setState {
	// the fields are copied one by one: a FlagSet holds a memo that must not be copied
	fset := &FlagSet{
		Flags:            old.fs.Flags,
		Segments:         old.fs.Segments,
		flagSigs:         old.fs.flagSigs,
		enc:              old.fs.enc,
		uses:             old.fs.uses,
		inlineLimits:     old.fs.inlineLimits,
		hasPendingInline: old.fs.hasPendingInline,
		dynTerms:         old.fs.dynTerms,
		Name:             old.fs.Name,
		State:            old.fs.State,
		Hash:             old.fs.Hash,
		APIKeys:          len(spec.keys),
		Rejected:         old.fs.Rejected,
		ModifiedAt:       now,
	}

	if fset.State == StateServing {
		fset.State = StateDegraded
	}

	status := *old.status
	status.State, status.APIKeys, status.Problems = fset.State, len(spec.keys), slices.Clone(notes)
	status.Doc = spec.doc

	return &setState{
		spec:      spec,
		fs:        fset,
		status:    &status,
		inputs:    old.inputs,
		segInputs: old.segInputs,
		notes:     notes,
		frozen:    true,
	}
}

// placeholderSet routes the keys of an invalid entry that never had a valid definition to a flag set that is
// pending and has no flags, so a valid key reaches the "not available" answer.
func (st *stage) placeholderSet(spec *setSpec, notes []Problem) *setState {
	now := st.dateOf(spec)
	segInputs := make([]*segState, len(spec.segSources))

	for idx, source := range spec.segSources {
		segInputs[idx] = st.segs[source]
	}

	return &setState{
		spec: spec, notes: notes, placeholder: true, segInputs: segInputs,
		fs: &FlagSet{Name: spec.name, State: StatePending, APIKeys: len(spec.keys), ModifiedAt: now},
		status: &FlagSetStatus{
			Name: spec.name, State: StatePending, Sources: spec.sources, Problems: slices.Clone(notes), Doc: spec.doc,
			APIKeys: len(spec.keys), Segments: st.placeholderCounts(spec),
		},
	}
}
