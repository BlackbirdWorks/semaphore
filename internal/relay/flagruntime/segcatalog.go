package flagruntime

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// MaxSegmentConflicts bounds the skipped definitions that /info lists for one flag set, and the new ones that the log
// lists for one build.
const MaxSegmentConflicts = 20

// maxConflictFlagSets bounds the flag sets that the log names for one skipped definition.
const maxConflictFlagSets = 5

// msgDefinedTwice is the log line of a skipped definition of a segment name.
const msgDefinedTwice = "a segment name is defined twice: the first definition stands, the later one is not loaded"

// msgMoreDefinedTwice is the log line that counts the skipped definitions over [MaxSegmentConflicts].
const msgMoreDefinedTwice = "more segment names are defined twice than are listed: the later definitions are not loaded"

// MaxUnresolvedNames bounds the unresolved names that /info and the log list.
const MaxUnresolvedNames = 5

// snapshotNotLoaded is the reason of a snapshot segment that has not completed its first pull.
const snapshotNotLoaded = "the segment is not loaded yet"

// PublicSetRefusal is the reason of a flag, served to in-process clients, that uses segments in a flag set without an
// API key: the members of a segment go only to the holders of the key of the flag set, and a public flag set has none.
const PublicSetRefusal = "the flag uses segments and is in a public flag set (a flag set without an API key): the " +
	"segment members are never written into its rules; evaluate it on the relay"

// SegmentConflict is a later definition of a segment name of a flag set, which is not loaded. It names the segment and
// the files (as connection/key), nothing of their content.
type SegmentConflict struct {
	// Name is the name of the segment.
	Name string `json:"name"`
	// Kept is the file whose definition stands.
	Kept string `json:"kept"`
	// Skipped is the file whose definition is not loaded: Kept itself for a name that one file defines twice.
	Skipped string `json:"skipped"`
}

// definitions are the segment definitions of the sources of a flag set, by name: what is loaded of them, and what is
// skipped.
type definitions struct {
	defs      map[string]*flagspec.SegmentDefinition
	sets      map[string]*segment.MemberSet
	owner     map[string]*segState
	hashes    map[string]uint64
	rejected  map[string]struct{}
	conflicts []SegmentConflict
}

// SetSegments is what the rules of a flag set can use as segments: the catalog of the generation, with the members
// of the static segments in memory. It is built when the flag set is built and never changed; an unchanged flag set
// keeps the same one, and the member sets are shared with the segments objects that hold them.
type SetSegments struct {
	// Catalog defines the segments of the flag set. A static segment is answered from memory; a dynamic segment has
	// a definition and no provider yet, so it answers by its failure policy and the evaluation reports
	// NOT_CONFIGURED.
	Catalog *segment.Catalog
	// members are the member sets of the static segments, shared with the segments objects that hold them: what a flag
	// that uses only static segments is written with for an in-process client.
	members map[string]*segment.MemberSet
	// snaps is, for each snapshot segment that the view serves, the member set that it held when the flag set was built
	// (nil before the first pull). The flag set was built with exactly these members: a flag set whose snapshots hold
	// other sets now is built again (see [SetSegments.snapshotsMoved]).
	snaps map[string]*segment.MemberSet
	// snapWhy is, for a snapshot segment that cannot be written into the rules whatever it holds, the reason.
	snapWhy map[string]string
	// snapConn is the connection of each snapshot segment that the definitions serve, held or not yet bound.
	snapConn map[string]string
	// View binds the served dynamic definitions of the catalog to the providers of the process, nil when none is
	// served. It is built with the catalog and carried over with it.
	View *segmentruntime.View
	// hashes is the content hash of each segment of the catalog, members included: what a flag that uses the segment
	// depends on, see [FlagSet.flagSigs].
	hashes map[string]uint64
	// conflicts are the definitions of the sources that are not loaded, sorted, each once.
	conflicts []SegmentConflict
	// Static and Dynamic are the numbers of segments of each kind.
	Static, Dynamic int
	// snapMaxID is the longest id that the relay looks up in a snapshot segment: a member over it is never matched by
	// the relay, so the segment is not written.
	snapMaxID int
	// RejectedDefinitions counts the dynamic definitions that the connections of the bootstrap file cannot serve:
	// they are rejected alone, stay in the catalog and answer as a segment without a provider.
	RejectedDefinitions int
}

// SegmentCounts is the number of segments of a flag set, in the status and in /info.
type SegmentCounts struct {
	// UnresolvedNames is the first of the unresolved names, sorted, at most [MaxUnresolvedNames]. Names only.
	UnresolvedNames []string `json:"unresolvedNames,omitempty"`
	// Conflicts is the first of the definitions that are not loaded, because an earlier one holds their name, at most
	// [MaxSegmentConflicts].
	Conflicts []SegmentConflict `json:"conflicts,omitempty"`
	// ConflictCount is the number of them.
	ConflictCount int `json:"conflictCount,omitzero"`
	// Static is the number of static segments (members in the document).
	Static int `json:"static"`
	// Dynamic is the number of dynamic segments (members in a store), the rejected ones included.
	Dynamic int `json:"dynamic"`
	// RejectedDefinitions is the number of dynamic definitions, among Dynamic, that the connections of the bootstrap
	// file cannot serve.
	RejectedDefinitions int `json:"rejectedDefinitions,omitzero"`
	// Unresolved is the number of segment names that the flags of the flag set use and that no segments object of
	// the flag set defines (a typo, or an object that is not in segmentSources): they answer "not a member" for ever.
	Unresolved int `json:"unresolved,omitzero"`
}

// segUse is what the rules of one flag use of the segments: the names, sorted, whether one is dynamic (its members are
// in a store) and whether one cannot be resolved by the flag set (no source defines it).
type segUse struct {
	// wide is the reason that the flag holds an integer outside the 32-bit range (see
	// [flagdef.InternalFlag.WideNumberRefusal]), empty for a flag that does not. It is copied from the parsed flag
	// cache; a flag that uses no segment and holds no such number has no entry.
	wide string
	// staticRefusal is the refusal reason known without inlining: lookup, unserved, unresolved, or public. Empty for
	// keyed flags whose segments may be written into the rules lazily.
	staticRefusal string
	names         []string
	missing       []string
	dynamic       bool
	unresolved    bool
	// lookup is true when one dynamic segment is in lookup mode: its members are never in the relay. unserved is true
	// when a snapshot segment is not served by this relay (no binding): it holds no members at all.
	lookup, unserved bool
	// public is true when the flag set has no API key: the members of its segments are never written into the rules of
	// its flags, so a client that evaluates them in process cannot, and the relay evaluates them.
	public bool
	kind   flagdef.SegmentKind
}

// inlineOutcome is the lazily computed result of writing the members of a flag's segments into its rules.
type inlineOutcome struct {
	// inlined is the flag with the members of its segments written in its rules, for an in-process client: set when
	// every segment it uses is static or a loaded snapshot and within the bounds. refusal is the reason otherwise.
	inlined *flagdef.InternalFlag
	refusal string
	// awaits are the snapshot segments of the flag that have not completed their first pull, for a flag that would be
	// written into the rules of an in-process client once they have: no other reason refuses it. Empty for any other.
	awaits []string
}

// inlineBuild is what the inlining of the flags of one flag set shares: the bounds and the lists of members that the
// build has made.
type inlineBuild struct {
	frags  *memberFragments
	limits InlineLimits
}

// memberFragment is a member set written once for the rules: the list of its members and what the bounds ask of it.
type memberFragment struct {
	list *flagdef.MemberList
	err  error
	// size is the bytes of the ids, longest the longest id.
	size, longest int
}

// memberFragments are the lists of the member sets of one build. A set is sorted and written once, however many flags
// of however many flag sets use it, so the work of a build is proportional to the members of the segments, not to the
// flags that use them. It is made for a build and dropped with it.
type memberFragments map[*segment.MemberSet]*memberFragment

// unresolvedSegments returns the sorted, distinct segment names that the flags use and the flag set cannot resolve.
func unresolvedSegments(uses map[string]segUse) []string {
	seen := map[string]struct{}{}

	for _, use := range uses {
		for _, name := range use.missing {
			seen[name] = struct{}{}
		}
	}

	return slices.Sorted(maps.Keys(seen))
}

// withUnresolved adds the unresolved names of a flag set to the counts of its segments (which are nil for a flag set
// with no segments object).
func withUnresolved(counts *SegmentCounts, uses map[string]segUse) *SegmentCounts {
	names := unresolvedSegments(uses)
	if len(names) == 0 {
		return counts
	}

	if counts == nil {
		counts = &SegmentCounts{}
	}

	counts.Unresolved = len(names)
	counts.UnresolvedNames = names[:min(len(names), MaxUnresolvedNames)]

	return counts
}

func (s *SetSegments) counts() *SegmentCounts {
	if s == nil {
		return nil
	}

	return &SegmentCounts{
		Static: s.Static, Dynamic: s.Dynamic, RejectedDefinitions: s.RejectedDefinitions,
		Conflicts:     s.conflicts[:min(len(s.conflicts), MaxSegmentConflicts)],
		ConflictCount: len(s.conflicts),
	}
}

// sortedConflicts is the list of the skipped definitions, each once, in one order.
func sortedConflicts(list []SegmentConflict) []SegmentConflict {
	slices.SortFunc(list, compareConflicts)

	return slices.Compact(list)
}

// compareConflicts is the order of the skipped definitions: by name, then by the files.
func compareConflicts(a, b SegmentConflict) int {
	return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Kept, b.Kept), cmp.Compare(a.Skipped, b.Skipped))
}

// noteConflicts logs each skipped definition once, however many flag sets have it: the line counts them and names the
// first. The same one that a later build finds again is not told again, and one that no flag set has is forgotten, so
// that a conflict that returns is told.
func (e *Engine) noteConflicts(ctx context.Context, sets map[string]*setState) {
	affected := map[SegmentConflict][]string{}

	for _, name := range slices.Sorted(maps.Keys(sets)) {
		if segments := sets[name].fs.Segments; segments != nil {
			for _, conflict := range segments.conflicts {
				affected[conflict] = append(affected[conflict], name)
			}
		}
	}

	told := e.toldConflicts
	e.toldConflicts = make(map[SegmentConflict]struct{}, len(affected))

	// the bound of one build is on the new ones: a conflict that was told before takes no place
	logged, notListed := 0, 0

	for _, conflict := range slices.SortedFunc(maps.Keys(affected), compareConflicts) {
		e.toldConflicts[conflict] = struct{}{}

		if _, was := told[conflict]; was {
			continue
		}

		if logged == MaxSegmentConflicts {
			notListed++

			continue
		}

		logged++
		names := affected[conflict]

		e.logger.LogAttrs(ctx, slog.LevelWarn, msgDefinedTwice,
			slog.String("segment", conflict.Name), slog.String("kept", conflict.Kept),
			slog.String("skipped", conflict.Skipped), slog.Int("flagSetCount", len(names)),
			slog.Any("flagSets", names[:min(len(names), maxConflictFlagSets)]))
	}

	if notListed > 0 {
		e.logger.LogAttrs(ctx, slog.LevelWarn, msgMoreDefinedTwice, slog.Int("notListed", notListed))
	}
}

func newDefinitions() *definitions {
	return &definitions{
		defs:     map[string]*flagspec.SegmentDefinition{},
		sets:     map[string]*segment.MemberSet{},
		owner:    map[string]*segState{},
		hashes:   map[string]uint64{},
		rejected: map[string]struct{}{},
	}
}

// add takes the definitions of one segments object, of the names that no earlier one holds.
func (d *definitions) add(held *segState) {
	for _, name := range held.repeated {
		if _, taken := d.owner[name]; !taken {
			d.conflicts = append(d.conflicts, SegmentConflict{Name: name, Kept: held.place, Skipped: held.place})
		}
	}

	for i := range held.doc.Segments {
		def := &held.doc.Segments[i]
		if first, taken := d.owner[def.Name]; taken {
			// a source that is listed twice is one file
			if first != held {
				d.conflicts = append(d.conflicts,
					SegmentConflict{Name: def.Name, Kept: first.place, Skipped: held.place})
			}

			continue
		}

		d.defs[def.Name] = def
		d.owner[def.Name] = held
		d.hashes[def.Name] = held.hashes[def.Name]

		if _, bad := held.rejected[def.Name]; bad {
			d.rejected[def.Name] = struct{}{}
		}

		if set, ok := held.sets[def.Name]; ok {
			d.sets[def.Name] = set
		}
	}
}

// setSegments resolves the segment sources of a flag set against the segments objects of the stage and builds its
// catalog. A source that is not a loaded segments object is a problem; the other sources still count. A name that is
// defined twice is defined by the first definition, in the order of the sources: unlike a flag, a later one is not
// loaded and is listed as a conflict.
func (st *stage) setSegments(spec *setSpec) ([]*segState, *SetSegments, []Problem) {
	if len(spec.segSources) == 0 {
		return nil, nil, nil
	}

	var (
		problems []Problem
		inputs   = make([]*segState, len(spec.segSources))
		merged   = newDefinitions()
	)

	for idx, source := range spec.segSources {
		held := st.segs[source]
		inputs[idx] = held

		if held == nil || !held.loaded {
			problems = append(problems, Problem{
				Code: flagspec.CodeUnresolvedSource, Subject: source,
				Reason: "the segment source is not a segments object that was loaded",
			})

			continue
		}

		merged.add(held)
	}

	defs, sets, owner, rejected := merged.defs, merged.sets, merged.owner, merged.rejected
	hashes := merged.hashes

	out := &SetSegments{
		hashes: make(map[string]uint64, len(defs)), RejectedDefinitions: len(rejected),
		conflicts: sortedConflicts(merged.conflicts),
	}
	list := make([]segment.Definition, 0, len(defs))

	for _, name := range sortedNames(defs) {
		def := defs[name]
		if def.Connection == "" {
			out.Static++
		} else {
			out.Dynamic++
		}

		_, bad := rejected[name]
		list = append(list, definitionOf(def, bad))
		out.hashes[name] = hashes[name]
	}

	view, live, bindProblems := st.bindView(out, defs, rejected, owner)
	problems = append(problems, bindProblems...)

	catalog, err := segment.NewCatalogWithLive(sets, live, list...)
	if err != nil {
		problems = append(problems, Problem{
			Code: flagspec.CodeUnresolvedSource, Reason: fmt.Sprintf("the segments of the flag set: %v", err),
		})

		return inputs, nil, problems
	}

	out.Catalog, out.View, out.members = catalog, view, sets

	if !st.b.opts.DisableInProcess {
		out.captureSnapshots(defs, rejected, st.inlineLimits())
	}

	return inputs, out, problems
}

// captureSnapshots reads, once, the member set of each snapshot segment that the view serves: the sets are what the
// flags of this flag set are written with for an in-process client, and what its signatures hash, so the flag set
// stays one consistent build of its flags and its members. A snapshot segment that cannot be written (its failure
// policy answers something else than not a member, its ids are normalized, it is not served) gets its reason.
func (s *SetSegments) captureSnapshots(
	defs map[string]*flagspec.SegmentDefinition, rejected map[string]struct{}, limits InlineLimits,
) {
	for _, name := range sortedNames(defs) {
		def := defs[name]
		if def.Connection == "" || segment.Mode(def.Mode).Effective() != segment.ModeSnapshot {
			continue
		}

		if _, bad := rejected[name]; bad {
			continue
		}

		if s.snapConn == nil {
			s.snapConn = map[string]string{}
		}

		s.snapConn[name] = def.Connection

		held, served := s.View.SnapshotMembers(name)
		if !served {
			continue
		}

		if s.snaps == nil {
			s.snaps = map[string]*segment.MemberSet{}
			s.snapWhy = map[string]string{}
			s.members = maps.Clone(s.members)

			if s.members == nil {
				s.members = map[string]*segment.MemberSet{}
			}
		}

		s.snaps[name] = held.Set
		s.snapMaxID = held.MaxID

		s.hashes[name] = mixUint(s.hashes[name], membersHash(held.Set, limits.IDs))

		if why := snapshotWhy(def, &held); why != "" {
			s.snapWhy[name] = why
		} else {
			s.members[name] = held.Set
		}
	}
}

// snapshotWhy is the reason that a snapshot segment cannot be written into the rules whatever it holds, empty for one
// that can: its failure policy answers something else than not a member, the relay normalizes its ids, or it holds no
// set yet.
func snapshotWhy(def *flagspec.SegmentDefinition, held *segmentruntime.SnapshotMembers) string {
	switch {
	case def.OnError != "" && segment.OnError(def.OnError) != segment.OnErrorNotMember:
		return "the failure policy of the segment is not notMember"
	case !held.Identity:
		return "the relay normalizes the ids of the segment"
	case held.Set == nil:
		return snapshotNotLoaded
	}

	return ""
}

// membersHash is the content hash of a member set: its size, and, for a set that is within the bound, its members, in
// no order. A set over the bound is never written, so only its size matters to what is served.
func membersHash(set *segment.MemberSet, maxIDs int) uint64 {
	if set == nil {
		return 0
	}

	sum := mixString(fnvOffset, strconv.Itoa(set.Len()))
	if set.Len() > maxIDs {
		return sum
	}

	for id := range set.All() {
		sum += hashString(id)
	}

	return sum
}

// snapshotsMoved reports whether a snapshot segment holds another member set than the one the flag set was built with.
func (s *SetSegments) snapshotsMoved() bool {
	if s == nil {
		return false
	}

	for name, built := range s.snaps {
		if now, _ := s.View.SnapshotMembers(name); now.Set != built {
			return true
		}
	}

	return false
}

func sortedNames(defs map[string]*flagspec.SegmentDefinition) []string {
	names := slices.AppendSeq(make([]string, 0, len(defs)), maps.Keys(defs))

	slices.Sort(names)

	return names
}

// definitionOf is the definition of the catalog for a document definition. A dynamic segment is only marked
// dynamic: the connection of the bootstrap file tells its store kind, and no provider serves it yet. A rejected
// definition (its connection is missing or cannot serve it) always answers not a member, whatever its failure policy
// says: it is a configuration error of this relay, not an outage that the publisher chose a policy for, and it never
// grants membership (a rule that says onError: match does not match either, because the answer is not unknown).
func definitionOf(def *flagspec.SegmentDefinition, rejected bool) segment.Definition {
	out := segment.Definition{
		Name: def.Name, OnError: segment.OnError(def.OnError),
	}

	if def.Connection != "" {
		out.Dynamic = true
		out.Mode = segment.Mode(def.Mode)
		out.MissingKey = segment.MissingKey(def.MissingKey)
		out.Layout = segment.Layout(def.Layout)
		out.Version = versionSpec(def.Version)
	}

	// Applied last: the missingKey of the document must not overwrite the rejection.
	if rejected {
		out.OnError = segment.OnErrorNotMember
		out.MissingKey = segment.MissingNotMember
	}

	return out
}

// definitionHashes is the content hash of each definition of a document, the members of a static segment included,
// computed once for the checksum of the object. A flag that uses a segment depends on it.
func definitionHashes(doc *flagspec.SegmentsDocument) map[string]uint64 {
	hashes := make(map[string]uint64, len(doc.Segments))

	for i := range doc.Segments {
		data, err := json.Marshal(&doc.Segments[i], jsonkit.Wire())
		if err != nil {
			data = []byte(doc.Segments[i].Name) // cannot happen for this struct; the name still tells the segment
		}

		hashes[doc.Segments[i].Name] = hashBytes(data)
	}

	return hashes
}

// sigsHash is an order independent hash of the signatures of a flag set: a flag set whose segments changed has
// another hash, as one whose flags changed.
func sigsHash(sigs map[string]uint64) uint64 {
	var sum uint64

	for flag, sig := range sigs {
		sum += mixUint(hashString(flag), sig)
	}

	return sum
}

// flagSignatures is, for each flag that uses segments, a hash of the segments that it uses: it changes when the
// members or the definition of one of them change, or when a segment appears or goes away. Flags that use no segment
// have none, so the cost is proportional to the flags that use segments.
func flagSignatures(refs map[string][]string, segments *SetSegments) map[string]uint64 {
	if segments == nil || len(refs) == 0 {
		return nil
	}

	sigs := make(map[string]uint64, len(refs))

	for flag, names := range refs {
		sig := fnvOffset
		for _, name := range names {
			sig = mixUint(mixString(sig, name), segments.hashes[name])
		}

		sigs[flag] = sig
	}

	return sigs
}

// classify sets what the segments of the use are: dynamic, of which kind, and the names that cannot be resolved.
func (use *segUse) classify(segments *SetSegments) {
	for _, name := range use.names {
		if segments == nil || segments.Catalog == nil {
			use.unresolved = true
			use.missing = append(use.missing, name)

			continue
		}

		def, ok := segments.Catalog.Lookup(name)

		switch {
		case !ok:
			use.unresolved = true
			use.missing = append(use.missing, name)
		case def.Dynamic:
			use.dynamic = true
			use.kind = max(use.kind, dynamicKind(def.Mode))
			use.lookup = use.lookup || dynamicKind(def.Mode) == flagdef.SegmentKindLookup

			if _, held := segments.snaps[name]; !held {
				use.unserved = true
			}
		}
	}
}

// awaitedSnapshots are the snapshot segments of a flag that wait for their first pull, when nothing else refuses the
// flag: the flag set has bytes left, and the flag holds no number that a 32-bit client reads wrongly.
func awaitedSnapshots(
	flag *flagdef.InternalFlag, use *segUse, inlined *flagdef.InternalFlag, segments *SetSegments, left int,
) []string {
	if flag == nil || left <= 0 || inlined != nil || use.public || use.lookup || use.unresolved ||
		use.wide != "" {
		return nil
	}

	var out []string

	for _, name := range use.names {
		_, held := segments.snaps[name]
		if _, known := segments.snapConn[name]; known && (!held || segments.snapWhy[name] == snapshotNotLoaded) {
			out = append(out, name)
		}
	}

	return out
}

// flagUses is, for each flag that uses segments or holds an integer outside the 32-bit range, the segments it uses and
// its cached wide-number refusal. Segment inlining is deferred until a caller asks for an in-process form; the returned
// bool reports whether any flag needs that lazy pass (either to inline its segments or to list awaited snapshots).
// When inProcess is false, only the classification fields needed for remote evaluation are filled.
func flagUses(
	refs map[string][]string, wide map[string]string, segments *SetSegments, public, inProcess bool,
) (map[string]segUse, bool) {
	if len(refs) == 0 && (!inProcess || len(wide) == 0) {
		return nil, false
	}

	size := len(refs)
	if inProcess {
		size += len(wide)
	}

	uses := make(map[string]segUse, size)
	pendingInline := false

	for flag, names := range refs {
		use := segUse{names: names, public: public}
		use.classify(segments)

		if inProcess && applyInProcessUse(&use, public) {
			pendingInline = true
		}

		uses[flag] = use
	}

	if inProcess {
		for key, reason := range wide {
			use := uses[key]
			use.wide = reason
			uses[key] = use
		}
	}

	return uses, pendingInline
}

// applyInProcessUse populates staticRefusal and reports whether the flag needs the lazy inlining pass.
func applyInProcessUse(use *segUse, public bool) bool {
	switch {
	case use.lookup || use.unserved || use.unresolved:
		use.staticRefusal = use.kind.Refusal()
	case public:
		use.staticRefusal = PublicSetRefusal
	}

	// Keyed flags that are neither lookup nor unresolved run the lazy pass for inlining and/or awaited snapshots.
	return !use.public && !use.lookup && !use.unresolved
}

// dynamicKind is the kind of segment that a dynamic segment of the mode is.
func dynamicKind(mode segment.Mode) flagdef.SegmentKind {
	if mode.Effective() == segment.ModeLookup {
		return flagdef.SegmentKindLookup
	}

	return flagdef.SegmentKindSnapshot
}

// placeholderCounts is what /info says of the segments of a flag set that is only a placeholder: the segments objects
// that its sources name, if any is loaded. It is nil when the flag set names none.
func (st *stage) placeholderCounts(spec *setSpec) *SegmentCounts {
	if len(spec.segSources) == 0 {
		return nil
	}

	merged := newDefinitions()

	for _, source := range spec.segSources {
		if held := st.segs[source]; held != nil && held.loaded {
			merged.add(held)
		}
	}

	conflicts := sortedConflicts(merged.conflicts)
	counts := &SegmentCounts{
		RejectedDefinitions: len(merged.rejected),
		Conflicts:           conflicts[:min(len(conflicts), MaxSegmentConflicts)],
		ConflictCount:       len(conflicts),
	}

	for _, def := range merged.defs {
		if def.Connection == "" {
			counts.Static++
		} else {
			counts.Dynamic++
		}
	}

	return counts
}

// nameSet is the set of names, nil for none.
func nameSet(names []string) map[string]struct{} {
	if len(names) == 0 {
		return nil
	}

	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}

	return set
}

// versionSpec is the version of a definition for the catalog; an interval that does not parse is left out (the
// document was validated before).
func versionSpec(version *flagspec.SegmentVersion) *segment.VersionSpec {
	if version == nil {
		return nil
	}

	spec := &segment.VersionSpec{Value: version.Value, Key: version.Key}

	if version.Interval != "" {
		interval, err := time.ParseDuration(version.Interval)
		if err == nil {
			spec.Interval = interval
		}
	}

	return spec
}

// bindView takes, for each dynamic definition that the relay can serve (a connection it knows), the binding of the
// segments object that defines it: built once for the object and shared by every flag set and generation, so a flag
// set binds nothing of its own. A definition that cannot be bound stays unserved and the flag set is degraded.
func (st *stage) bindView(
	out *SetSegments,
	defs map[string]*flagspec.SegmentDefinition,
	rejected map[string]struct{},
	owner map[string]*segState,
) (*segmentruntime.View, map[string]segment.Live, []Problem) {
	env := st.b.opts.Segments
	if !env.Enabled() || out.Dynamic == out.RejectedDefinitions {
		return nil, nil, nil
	}

	var names []string

	caches := map[string]*segmentruntime.Cache{}

	for _, name := range sortedNames(defs) {
		if _, bad := rejected[name]; bad || defs[name].Connection == "" {
			continue
		}

		names = append(names, name)
		caches[name] = owner[name].binds
	}

	view, live, failures := env.NewView(names, caches)

	var problems []Problem

	for _, failure := range failures {
		problems = append(problems, Problem{
			Code: flagspec.CodeUnresolvedSource, Subject: failure.Name,
			Reason: fmt.Sprintf("the dynamic segment %q is not served: %v", failure.Name, failure.Err),
		})
	}

	return view, live, problems
}

// dynamicTerms is, for each flag that uses a served dynamic segment, the segment terms of its rules that the view
// serves. It parses the rules of those flags only, when the flag set is built.
func dynamicTerms(
	svc *flagdef.Service, flags map[string]*flagdef.InternalFlag, uses map[string]segUse, segments *SetSegments,
) map[string][]segment.Term {
	if segments == nil || segments.View == nil {
		return nil
	}

	var out map[string][]segment.Term

	for key, use := range uses {
		if !use.dynamic {
			continue
		}

		flag, ok := flags[key]
		if !ok {
			continue
		}

		var terms []segment.Term

		for _, term := range flag.SegmentTerms(svc) {
			if segments.View.Serves(term.Name) {
				terms = append(terms, term)
			}
		}

		if len(terms) == 0 {
			continue
		}

		if out == nil {
			out = map[string][]segment.Term{}
		}

		out[key] = terms
	}

	return out
}

func (fragments *memberFragments) of(set *segment.MemberSet) *memberFragment {
	if *fragments == nil {
		*fragments = memberFragments{}
	}

	if held, ok := (*fragments)[set]; ok {
		return held
	}

	ids := slices.Collect(set.All())
	out := &memberFragment{}

	for _, id := range ids {
		out.size += len(id)
		out.longest = max(out.longest, len(id))
	}

	out.list, out.err = flagdef.NewMemberList(ids)
	(*fragments)[set] = out

	return out
}

// inlineFlag is the flag with the members of its static segments written in its rules (see
// [flagdef.InternalFlag.InlineLists]), the bytes that it took, or the reason that it cannot be. A segment is written
// when it has at most limits.IDs members and its members take at most limits.Bytes; a flag takes at most
// limits.FlagBytes and no more than left, the bytes that the flag set has left. The reason says which bound is
// exceeded, with the numbers, and never names a member.
func inlineFlag(
	flag *flagdef.InternalFlag, segments *SetSegments, build *inlineBuild, left int,
) (*flagdef.InternalFlag, int, string) {
	if flag == nil || segments == nil {
		return nil, 0, ""
	}

	limits := build.limits

	if left <= 0 {
		return nil, 0, flagSetBoundReason(limits)
	}

	inlined, used, err := flag.InlineLists(func(name string) (*flagdef.MemberList, error) {
		set, ok := segments.members[name]
		if !ok {
			why := segments.snapWhy[name]
			if why == "" {
				why = "the segment has no members in the relay"
			}

			return nil, fmt.Errorf("%w: %s", flagdef.ErrNotInlinable, why)
		}

		_, snapshot := segments.snaps[name]

		if set.Len() > limits.IDs {
			return nil, fmt.Errorf(
				"%w: a segment has %d ids, the bound is %d", flagdef.ErrNotInlinable, set.Len(), limits.IDs,
			)
		}

		frag := build.frags.of(set)

		if snapshot && frag.longest > segments.snapMaxID {
			return nil, fmt.Errorf(
				"%w: a member is longer than the %d bytes that the relay looks up", flagdef.ErrNotInlinable,
				segments.snapMaxID,
			)
		}

		if frag.size > limits.Bytes {
			return nil, fmt.Errorf(
				"%w: a segment has %d bytes of ids, the bound is %d", flagdef.ErrNotInlinable, frag.size, limits.Bytes,
			)
		}

		return frag.list, frag.err
	}, min(limits.FlagBytes, left))
	if err != nil {
		if errors.Is(err, flagdef.ErrInlineBudget) && left < limits.FlagBytes {
			return nil, 0, flagSetBoundReason(limits)
		}

		return nil, 0, flagdef.InlineRefusalPrefix + err.Error() + "; evaluate it on the relay"
	}

	return inlined, used, ""
}

// flagSetBoundReason is the reason of a flag that the bound of the bytes of one flag set keeps from being written.
func flagSetBoundReason(limits InlineLimits) string {
	return fmt.Sprintf("%sthe flags of the flag set would take more than %d bytes of ids in their rules; "+
		"evaluate it on the relay", flagdef.InlineRefusalPrefix, limits.FlagSetBytes)
}

// inlineLimits are the bounds of the builder.
func (st *stage) inlineLimits() InlineLimits { return st.b.inline }
